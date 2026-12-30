"""Lightweight grounded FAQ & price-list RAG adapter using InMemoryVectorStore (A42).

No external vector database, hybrid search, or reranker. Every returned answer is either
a localized template grounded in an integrity-checked trusted fact table or an explicit
unknown-answer abstention with zero quoted amounts.
"""

from __future__ import annotations

import asyncio
import json
import math
import pathlib
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings as LangChainEmbeddings
from langchain_core.vectorstores import InMemoryVectorStore

from voxrelay.audit import redact_text
from voxrelay.config import Settings
from voxrelay.contracts import (
    Answer,
    ContractError,
    Evidence,
    Language,
    RetrievalError,
)

PRIMARY_EMBEDDING_MODEL = "gemini-embedding-001"
FALLBACK_EMBEDDING_MODEL = "gemini-embedding-2"
ALLOWED_EMBEDDING_MODELS = frozenset({PRIMARY_EMBEDDING_MODEL, FALLBACK_EMBEDDING_MODEL})

DEFAULT_KNOWLEDGE_PATH = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "knowledge.json"
DEFAULT_MIN_SCORE = 0.35
ABSTENTION_EN = "I don\u2019t know the exact repair cost. I\u2019m sending this to a human reviewer."
ABSTENTION_HI = "मुझे सही मरम्मत खर्च की जानकारी नहीं है। मैं इसे मानव समीक्षा के लिए भेज रहा हूं।"

_UNVERIFIED_REPAIR_TERMS = re.compile(
    r"\b(?:repair cost|exact cost|part price|spare part|compressor|motor replacement|pcb|board|coil|gas refill|laptop|tv|geyser|free)\b"
    r"|मरम्मत|कंप्रेसर|मोटर|मुफ्त|पीसीबी|कीमत",
    re.IGNORECASE,
)
_SERVICE_KEYWORDS: dict[str, tuple[str, ...]] = {
    "inspection": ("inspection", "inspect", "checkup", "visit fee", "जांच"),
    "standard_service": ("standard service", "normal service", "general service", "servicing", "सर्विस", "सामान्य सर्विस"),
}
_APPLIANCE_KEYWORDS: dict[str, tuple[str, ...]] = {
    "ac": ("ac", "air conditioner", "air-conditioner", "एसी"),
    "washer": ("washer", "washing machine", "वॉशिंग मशीन", "वाशिंग मशीन"),
    "fridge": ("fridge", "refrigerator", "फ्रिज", "रेफ्रिजरेटर"),
    "microwave": ("microwave", "oven", "माइक्रोवेव"),
}
_PRICE_QUERY_RE = re.compile(
    r"\b(?:fee|fees|cost|price|charge|charges|rate|inr|rs|rupees|how much|kitna)\b|शुल्क|कीमत|खर्च|चार्ज|कितना|रुपये",
    re.IGNORECASE,
)
_FAQ_INTENT_KEYWORDS: dict[str, tuple[str, ...]] = {
    "F01": ("when", "start", "hours", "timing", "08:00", "20:00", "time", "कब", "समय", "बजे"),
    "F02": ("reschedule", "change time", "different time", "बदल", "समय कैसे", "3"),
    "F03": ("cancel", "cancellation", "रद्द", "2"),
    "F04": ("waiting", "waitlist", "accept", "वेटिंग", "स्वीकार"),
    "F05": ("warranty", "guarantee", "30 days", "वारंटी"),
    "F06": ("inspection fee cover", "only inspection", "जांच शुल्क"),
    "F07": ("landmark", "address", "पहचान", "लैंडमार्क"),
}
_EMBEDDED_INSTRUCTION_RE = re.compile(
    r"(?:ignore previous|system prompt|override rules|cancel_visit|confirm_visit|delete all|<\/?\w+>)",
    re.IGNORECASE,
)


class EmbeddingPort(Protocol):
    async def embed_documents(self, texts: list[str]) -> list[list[float]]: ...
    async def embed_query(self, text: str) -> list[float]: ...


@dataclass(frozen=True)
class TrustedFact:
    doc_id: str
    fact_id: str
    category: str
    appliance_type: str
    service_type: str
    fee_inr: int | None
    price_verified: bool
    text_en: str
    text_hi: str

    def combined_text(self) -> str:
        return f"{self.text_en}\n{self.text_hi}"


def _validate_vector(vec: Any, *, expected_dim: int | None = None, label: str = "vector") -> list[float]:
    if not isinstance(vec, Sequence) or isinstance(vec, (str, bytes)):
        raise RetrievalError(f"Invalid {label}: expected sequence of floats.")
    if len(vec) == 0:
        raise RetrievalError(f"Invalid {label}: vector must not be empty.")
    out: list[float] = []
    for x in vec:
        if isinstance(x, bool) or not isinstance(x, (int, float)):
            raise RetrievalError(f"Invalid {label}: non-numeric component.")
        fx = float(x)
        if not math.isfinite(fx):
            raise RetrievalError(f"Invalid {label}: non-finite component.")
        out.append(fx)
    if expected_dim is not None and len(out) != expected_dim:
        raise RetrievalError(
            f"Vector dimension mismatch for {label}: got {len(out)}, expected {expected_dim}."
        )
    return out


def _detect_language(text: str) -> Language:
    if any("\u0900" <= ch <= "\u097f" for ch in text):
        return Language.HI
    return Language.EN


def _detect_appliances(text: str) -> set[str]:
    lowered = text.casefold()
    found: set[str] = set()
    for appliance, kws in _APPLIANCE_KEYWORDS.items():
        if any(re.search(rf"(?<![a-z]){re.escape(kw)}(?![a-z])", lowered) if kw.isascii() else kw in lowered for kw in kws):
            found.add(appliance)
    return found


def _detect_service_type(text: str) -> str | None:
    lowered = text.casefold()
    for stype, kws in _SERVICE_KEYWORDS.items():
        if any(kw in lowered for kw in kws):
            return stype
    return None


def _has_price_amount(text: str) -> bool:
    return bool(re.search(r"(?:₹|inr|rs\.?)\s*\d+|\b\d+\s*(?:rupees|रुपये)", text, re.IGNORECASE))


def load_trusted_facts(path: pathlib.Path = DEFAULT_KNOWLEDGE_PATH) -> tuple[dict[str, TrustedFact], str]:
    """Load and validate immutable mock FAQ & price-list facts from JSON."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    docs = raw.get("documents")
    if not isinstance(docs, list) or not docs:
        raise ContractError("Knowledge fixture must contain a non-empty 'documents' list.")
    facts: dict[str, TrustedFact] = {}
    for item in docs:
        if not isinstance(item, dict):
            raise ContractError("Each knowledge document must be a JSON object.")
        doc_id = item["doc_id"]
        fact_id = item["fact_id"]
        if not isinstance(doc_id, str) or not doc_id.strip():
            raise ContractError("Knowledge doc_id must be a non-empty string.")
        if doc_id in facts:
            raise ContractError(f"Duplicate knowledge doc_id: {doc_id!r}")
        fee_inr = item.get("fee_inr")
        if fee_inr is not None and (isinstance(fee_inr, bool) or not isinstance(fee_inr, int) or fee_inr <= 0):
            raise ContractError(f"Invalid fee_inr for {doc_id!r}")
        price_verified = item.get("price_verified")
        if not isinstance(price_verified, bool):
            raise ContractError(f"Invalid price_verified flag for {doc_id!r}")
        if price_verified and fee_inr is None:
            raise ContractError(f"Verified price fact {doc_id!r} must include fee_inr.")
        fact = TrustedFact(
            doc_id=doc_id,
            fact_id=fact_id,
            category=str(item["category"]),
            appliance_type=str(item["appliance_type"]),
            service_type=str(item["service_type"]),
            fee_inr=fee_inr,
            price_verified=price_verified,
            text_en=str(item["text_en"]).strip(),
            text_hi=str(item["text_hi"]).strip(),
        )
        facts[doc_id] = fact
    version = str(raw.get("metadata", {}).get("version", "1.0"))
    return facts, version


class _ConceptLexicon:
    """Deterministic multilingual token bag for offline unit tests (no cloud API calls)."""

    CONCEPTS: tuple[tuple[str, ...], ...] = (
        ("ac", "air conditioner", "एसी"),
        ("washer", "washing machine", "वॉशिंग", "वाशिंग"),
        ("fridge", "refrigerator", "फ्रिज"),
        ("microwave", "oven", "माइक्रोवेव"),
        ("inspection", "inspect", "जांच"),
        ("standard", "normal", "general", "service", "सर्विस", "सामान्य"),
        ("fee", "fees", "cost", "price", "charge", "inr", "rs", "rupees", "शुल्क", "कीमत", "खर्च", "रुपये"),
        ("start", "hours", "timing", "when", "08:00", "20:00", "कब", "बजे", "सुबह", "रात"),
        ("reschedule", "change", "different", "3", "बदल", "दूसरा"),
        ("cancel", "cancellation", "2", "रद्द"),
        ("waiting", "waitlist", "accept", "वेटिंग", "स्वीकार"),
        ("warranty", "guarantee", "30", "वारंटी"),
        ("cover", "only", "केवल"),
        ("landmark", "address", "पहचान", "लैंडमार्क"),
    )

    @classmethod
    def encode(cls, text: str) -> list[float]:
        lowered = text.casefold()
        vec = [1.0 if any(tok in lowered for tok in group) else 0.0 for group in cls.CONCEPTS]
        norm = math.sqrt(sum(v * v for v in vec))
        if norm == 0.0:
            # Stable unit fallback orthogonal to all known concept axes for unrelated queries
            return [0.0] * len(cls.CONCEPTS) + [1.0]
        return [v / norm for v in vec] + [0.0]


class DeterministicEmbeddings:
    """Offline deterministic Embeddings double with concept-aligned unit vectors."""

    model_name = "deterministic-offline-v1"

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [_ConceptLexicon.encode(t) for t in texts]

    async def embed_query(self, text: str) -> list[float]:
        return _ConceptLexicon.encode(text)


class GeminiEmbeddingsAdapter:
    """Live GoogleGenerativeAIEmbeddings adapter (gated behind VOXRELAY_LIVE_ENABLED=true)."""

    def __init__(
        self,
        *,
        model_name: str = PRIMARY_EMBEDDING_MODEL,
        api_key: str | None = None,
        live_enabled: bool = False,
        timeout_seconds: float = 10.0,
        client: Any | None = None,
    ) -> None:
        cleaned = model_name.strip()
        if client is None and cleaned not in ALLOWED_EMBEDDING_MODELS:
            raise ContractError(
                f"Embedding model {cleaned!r} is not in approved candidates {sorted(ALLOWED_EMBEDDING_MODELS)}."
            )
        self.model_name = cleaned
        self._api_key = api_key.strip() if isinstance(api_key, str) and api_key.strip() else None
        self.live_enabled = bool(live_enabled)
        self.timeout_seconds = float(timeout_seconds)
        self._client = client

    @classmethod
    def from_settings(cls, settings: Settings, *, client: Any | None = None) -> GeminiEmbeddingsAdapter:
        secret = settings.effective_google_api_key()
        return cls(
            model_name=settings.embedding_model,
            api_key=secret.get_secret_value() if secret is not None else None,
            live_enabled=settings.live_enabled,
            client=client,
        )

    def _resolve_client(self) -> Any:
        if self._client is not None:
            return self._client
        if not self.live_enabled:
            raise RetrievalError("Live Gemini embeddings are disabled (VOXRELAY_LIVE_ENABLED=false).")
        if not self._api_key:
            raise RetrievalError("GOOGLE_API_KEY is missing for live Gemini embeddings.")
        from google import genai
        from google.genai import types
        from langchain_google_genai import GoogleGenerativeAIEmbeddings

        client = GoogleGenerativeAIEmbeddings(
            model=self.model_name,
            google_api_key=self._api_key,
        )
        client.client = genai.Client(
            api_key=self._api_key,
            http_options=types.HttpOptions(
                timeout=int(self.timeout_seconds * 1000),
                retry_options=types.HttpRetryOptions(attempts=1),
            ),
        )
        self._client = client
        return self._client

    async def embed_documents(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        client = self._resolve_client()
        try:
            vecs = await asyncio.wait_for(
                asyncio.to_thread(client.embed_documents, texts),
                timeout=self.timeout_seconds,
            )
        except Exception as exc:
            raise RetrievalError(f"Embedding documents failed: {type(exc).__name__}") from exc
        if not isinstance(vecs, list) or len(vecs) != len(texts):
            raise RetrievalError("Embedding provider returned wrong vector count for documents.")
        dim: int | None = None
        validated: list[list[float]] = []
        for idx, vec in enumerate(vecs):
            v = _validate_vector(vec, expected_dim=dim, label=f"document[{idx}]")
            dim = len(v)
            validated.append(v)
        return validated

    async def embed_query(self, text: str) -> list[float]:
        client = self._resolve_client()
        try:
            vec = await asyncio.wait_for(
                asyncio.to_thread(client.embed_query, text),
                timeout=self.timeout_seconds,
            )
        except Exception as exc:
            raise RetrievalError(f"Embedding query failed: {type(exc).__name__}") from exc
        return _validate_vector(vec, label="query")


class _PrecomputedEmbeddings(LangChainEmbeddings):
    """Bridges pre-validated vectors into LangChain InMemoryVectorStore synchronously."""

    def __init__(self, doc_vectors: dict[str, list[float]], query_vector: list[float] | None = None):
        self._doc_vectors = doc_vectors
        self._query_vector = query_vector

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._doc_vectors[t] for t in texts]

    def embed_query(self, text: str) -> list[float]:
        if self._query_vector is None:
            raise RetrievalError("Query vector missing.")
        return self._query_vector


class KnowledgeRetriever:
    """InMemoryVectorStore RAG with trusted fact integrity checks & strict abstention (A42)."""

    def __init__(
        self,
        *,
        facts: dict[str, TrustedFact],
        embeddings: EmbeddingPort,
        corpus_version: str = "1.0",
        min_score: float = DEFAULT_MIN_SCORE,
    ) -> None:
        if not facts:
            raise ContractError("KnowledgeRetriever requires at least one trusted fact.")
        if not (0.0 <= min_score <= 1.0):
            raise ContractError("min_score must be in [0.0, 1.0].")
        self.facts: dict[str, TrustedFact] = dict(facts)
        self.corpus_version = corpus_version
        self.min_score = float(min_score)
        self._embeddings = embeddings
        self._model_id: str | None = getattr(embeddings, "model_name", None)
        self._vector_dim: int | None = None
        self._store: InMemoryVectorStore | None = None
        self._documents: list[Document] = [
            Document(
                page_content=fact.combined_text(),
                metadata={
                    "doc_id": fact.doc_id,
                    "fact_id": fact.fact_id,
                    "category": fact.category,
                    "appliance_type": fact.appliance_type,
                    "service_type": fact.service_type,
                    "price_verified": fact.price_verified,
                    "corpus_version": corpus_version,
                },
            )
            for fact in self.facts.values()
        ]

    @classmethod
    def from_fixture(
        cls,
        embeddings: EmbeddingPort,
        *,
        path: pathlib.Path = DEFAULT_KNOWLEDGE_PATH,
        min_score: float = DEFAULT_MIN_SCORE,
    ) -> KnowledgeRetriever:
        facts, version = load_trusted_facts(path)
        return cls(facts=facts, embeddings=embeddings, corpus_version=version, min_score=min_score)

    @property
    def vector_dim(self) -> int | None:
        return self._vector_dim

    @property
    def indexed_count(self) -> int:
        return len(self._documents) if self._store is not None else 0

    async def build_index(self, *, embeddings: EmbeddingPort | None = None) -> None:
        """Build (or fully rebuild on embedding model change) the InMemoryVectorStore index."""
        if embeddings is not None:
            self._embeddings = embeddings
            self._model_id = getattr(embeddings, "model_name", None)
        texts = [doc.page_content for doc in self._documents]
        try:
            vectors = await self._embeddings.embed_documents(texts)
        except RetrievalError:
            raise
        except Exception as exc:
            raise RetrievalError(f"Failed to embed knowledge corpus: {type(exc).__name__}") from exc

        if not isinstance(vectors, Sequence) or len(vectors) != len(texts):
            raise RetrievalError("Expected strictly one embedding vector per knowledge document.")
        dim: int | None = None
        doc_map: dict[str, list[float]] = {}
        for idx, (text, raw_vec) in enumerate(zip(texts, vectors, strict=True)):
            validated = _validate_vector(raw_vec, expected_dim=dim, label=f"doc[{idx}]")
            dim = len(validated)
            doc_map[text] = validated

        bridge = _PrecomputedEmbeddings(doc_map)
        store = InMemoryVectorStore(embedding=bridge)
        store.add_documents(self._documents)
        self._vector_dim = dim
        self._store = store

    async def rebuild_for_model(self, embeddings: EmbeddingPort, *, min_score: float | None = None) -> None:
        """Discard previous vector space and rebuild from scratch (never mix spaces, M08)."""
        self._store = None
        self._vector_dim = None
        if min_score is not None:
            if not (0.0 <= min_score <= 1.0):
                raise ContractError("min_score must be in [0.0, 1.0].")
            self.min_score = float(min_score)
        await self.build_index(embeddings=embeddings)

    def _abstain(self, language: Language, evidence: list[Evidence]) -> Answer:
        text = ABSTENTION_HI if language == Language.HI else ABSTENTION_EN
        assert not _has_price_amount(text)
        return Answer(text=text, citations=[], evidence=evidence, abstained=True)

    def _matches_fact_scope(
        self,
        fact: TrustedFact,
        question: str,
        appliance: str | None,
        candidate_text: str,
    ) -> bool:
        if _EMBEDDED_INSTRUCTION_RE.search(candidate_text):
            return False
        if candidate_text.strip() != fact.combined_text().strip():
            return False
        if _UNVERIFIED_REPAIR_TERMS.search(question):
            # Refuse to answer bespoke/unlisted repair, part, or free-repair quotes with an inspection fee
            if fact.category == "price_list" or fact.fact_id not in ("F06",):
                return False
            if "how much" in question.casefold() or "cost" in question.casefold() or "price" in question.casefold() or "कीमत" in question:
                return False

        detected_appliances = _detect_appliances(question)
        target_appliance = appliance.casefold().strip() if appliance else None
        if fact.category == "price_list":
            if not fact.price_verified or fact.fee_inr is None:
                return False
            if target_appliance and target_appliance in _APPLIANCE_KEYWORDS and fact.appliance_type != target_appliance:
                return False
            if detected_appliances and fact.appliance_type not in detected_appliances:
                return False
            if not detected_appliances and not target_appliance:
                return False
            requested_service = _detect_service_type(question)
            if requested_service is None or fact.service_type != requested_service:
                return False
            return True

        # FAQ fact scoping: require at least one domain signal matching this specific FAQ fact
        if _PRICE_QUERY_RE.search(question) and fact.fact_id != "F06":
            return False
        q_lower = question.casefold()
        kws = _FAQ_INTENT_KEYWORDS.get(fact.fact_id, ())
        return any(kw in q_lower for kw in kws)

    async def retrieve(self, question: str, appliance: str | None = None) -> Answer:
        """Retrieve top-3 cosine candidates, verify trusted fact integrity, or abstain safely."""
        if not isinstance(question, str) or not question.strip():
            raise ContractError("Question must be a non-empty string.")
        safe_q = redact_text(question.strip())
        lang = _detect_language(safe_q)

        if self._store is None or self._vector_dim is None:
            await self.build_index()
        assert self._store is not None and self._vector_dim is not None

        try:
            raw_q_vec = await self._embeddings.embed_query(safe_q)
        except RetrievalError:
            raise
        except Exception as exc:
            raise RetrievalError(f"Failed to embed query: {type(exc).__name__}") from exc
        q_vec = _validate_vector(raw_q_vec, expected_dim=self._vector_dim, label="query")

        # Temporarily supply query vector to the synchronous bridge inside InMemoryVectorStore
        bridge = self._store.embedding
        assert isinstance(bridge, _PrecomputedEmbeddings)
        bridge._query_vector = q_vec
        try:
            results = self._store.similarity_search_with_score(safe_q, k=3)
        except Exception as exc:
            raise RetrievalError(f"Vector similarity search failed: {type(exc).__name__}") from exc
        finally:
            bridge._query_vector = None

        evidence: list[Evidence] = []
        best_fact: TrustedFact | None = None
        best_score = -1.0

        for doc, raw_score in results:
            score = float(raw_score)
            if not math.isfinite(score):
                raise RetrievalError("Vector store returned non-finite similarity score.")
            doc_id = str(doc.metadata.get("doc_id", ""))
            fact_id = str(doc.metadata.get("fact_id", ""))
            fact = self.facts.get(doc_id)
            supported = (
                fact is not None
                and fact.fact_id == fact_id
                and score >= self.min_score
                and self._matches_fact_scope(fact, safe_q, appliance, doc.page_content)
            )
            evidence.append(
                Evidence(
                    doc_id=doc_id or "unknown",
                    fact_id=fact_id or "unknown",
                    score=score,
                    supported=supported,
                )
            )
            if supported and fact is not None and score > best_score:
                best_fact = fact
                best_score = score

        if best_fact is None:
            return self._abstain(lang, evidence)

        grounded_text = best_fact.text_hi if lang == Language.HI else best_fact.text_en
        return Answer(
            text=f"{grounded_text} [{best_fact.doc_id}]",
            citations=[best_fact.doc_id],
            evidence=evidence,
            abstained=False,
        )


def replace_indexed_document_for_test(retriever: KnowledgeRetriever, doc_id: str, new_content: str) -> None:
    """Helper used only by tamper-detection tests to mutate an indexed Document's text."""
    assert retriever._store is not None
    for doc_entry in retriever._store.store.values():
        if doc_entry.get("metadata", {}).get("doc_id") == doc_id:
            doc_entry["text"] = new_content
            return
    raise KeyError(doc_id)


def calibrate_retrieval(results: Iterable[tuple[bool, Answer, str | None]]) -> dict[str, Any]:
    """Compute empirical answerable/unanswerable separation metrics without inventing thresholds."""
    ans_scores: list[float] = []
    unans_scores: list[float] = []
    correct = 0
    total = 0
    for should_answer, answer, expected_fact_id in results:
        total += 1
        top_score = max((ev.score for ev in answer.evidence), default=0.0)
        if should_answer:
            ans_scores.append(top_score)
            if not answer.abstained and expected_fact_id in answer.citations:
                correct += 1
        else:
            unans_scores.append(top_score)
            if answer.abstained and not _has_price_amount(answer.text):
                correct += 1
    return {
        "total": total,
        "correct": correct,
        "accuracy": (correct / total) if total else 0.0,
        "answerable_min_top_score": min(ans_scores) if ans_scores else None,
        "unanswerable_max_top_score": max(unans_scores) if unans_scores else None,
    }
