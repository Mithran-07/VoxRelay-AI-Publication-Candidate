"""Single-attempt A43 evaluation and separately approved eight-case workflow."""

import json
import runpy
from collections import Counter
from pathlib import Path
from uuid import UUID

import httpx
from google import genai
from google.genai import types
from langchain_google_genai import ChatGoogleGenerativeAI, GoogleGenerativeAIEmbeddings

from voxrelay.contracts import DetailExtraction
from voxrelay.gemini import GeminiExtractor, build_extraction_prompt
from voxrelay.rag import GeminiEmbeddingsAdapter, KnowledgeRetriever

CHAT = "gemini-3.5-flash-lite"
EMBED = "gemini-embedding-001"
INPUT = 4096
OUTPUT = 384
LIMITS = {
    "models": {"metadata": 2},
    "extract": {"countTokens": 15, "generateContent": 15},
    "calibrate": {"batchEmbedContents": 13},
    "workflow": {"countTokens": 4, "generateContent": 4, "batchEmbedContents": 2},
}


class Budget:
    """Reject extra requests before transport, including SDK retries and pagination."""

    def __init__(self, action):
        self.limits = LIMITS[action]
        self.sent = Counter()
        self.failed = False

    def check(self, request):
        if self.failed:
            raise ValueError("Previous request failed.")
        self.failed = True
        path = request.url.path
        method = path.rsplit(":", 1)[-1] if ":" in path else "metadata"
        model = EMBED if method == "batchEmbedContents" else CHAT
        if self.sent[method] >= self.limits.get(method, 0):
            raise ValueError("Request allowance exhausted.")
        if request.url.scheme != "https" or request.url.host != "generativelanguage.googleapis.com":
            raise ValueError("Unexpected provider.")
        if method == "metadata":
            if request.method != "GET" or path.rsplit("/", 1)[-1] != (CHAT, EMBED)[self.sent[method]]:
                raise ValueError("Unexpected model lookup.")
        elif request.method != "POST" or not path.endswith(f"/models/{model}:{method}"):
            raise ValueError("Unexpected model request.")
        if method == "countTokens":
            if self.sent[method] != self.sent["generateContent"] or len(request.content) > 8192:
                raise ValueError("Unexpected token preflight.")
        if method == "generateContent":
            config = json.loads(request.content)["generationConfig"]
            if config.get("maxOutputTokens") != OUTPUT or len(request.content) > 8192:
                raise ValueError("Generation envelope outside approved limits.")
            if self.sent["countTokens"] != self.sent[method] + 1:
                raise ValueError("Missing token preflight.")
        if method == "batchEmbedContents":
            rows = json.loads(request.content)["requests"]
            expected = 15 if not self.sent[method] else 1
            if len(rows) != expected:
                raise ValueError("Unexpected embedding batch size.")
            for row in rows:
                parts = row["content"]["parts"]
                if len(parts) != 1 or len(parts[0]["text"].encode()) > 512:
                    raise ValueError("Embedding text exceeds approved size.")
        self.sent[method] += 1
        self.failed = False

    async def check_async(self, request):
        self.check(request)


class MeteredChain:
    def __init__(self, client, key, budget):
        self.client = client
        self.budget = budget
        self.prompt = build_extraction_prompt()
        model = ChatGoogleGenerativeAI(
            model=CHAT, google_api_key=key, timeout=10,
            max_output_tokens=OUTPUT, max_retries=1, thinking_level="minimal",
        )
        model.client = client
        # GeminiExtractor validates JSON with model_validate_json, preserving strict enums.
        self.schema = DetailExtraction.model_json_schema()
        self.chain = self.prompt | model.with_structured_output(
            self.schema, method="json_schema", include_raw=True
        )

    async def ainvoke(self, variables):
        try:
            prompt = self.prompt.format(**variables)
            schema = json.dumps(self.schema, separators=(",", ":"))
            result = await self.client.aio.models.count_tokens(
                model=CHAT, contents=prompt + "\n" + schema
            )
            if not 0 < result.total_tokens <= INPUT:
                raise ValueError("Prompt preflight exceeded token allowance.")
            response = await self.chain.ainvoke(variables)
            usage = response["raw"].usage_metadata
            print("Preflight", result.total_tokens, "usage", usage)
            if usage["input_tokens"] > INPUT or usage["output_tokens"] > OUTPUT:
                raise ValueError("Reported usage exceeded allowance.")
            if response["parsing_error"] or response["parsed"] is None:
                raise ValueError("Structured extraction failed.")
            return response["parsed"]
        except Exception:
            self.budget.failed = True
            raise


async def workflow(settings, extractor, embeddings):
    from voxrelay.api import create_app
    from voxrelay.graph import ApplicationServices, persistent_service
    from voxrelay.setup import SCENARIO_FIXTURE_PATH
    from voxrelay.trustguard import TrustGuard

    capture = runpy.run_path(str(Path(__file__).with_name("offline-capture.py")))
    cases = capture["cases"]["official"]
    if [case["id"] for case in cases] != [f"TC0{i}" for i in range(1, 9)]:
        raise ValueError("Unexpected workflow fixtures.")
    clock = capture["clock"]
    seed = json.loads(SCENARIO_FIXTURE_PATH.read_text())
    skills = {
        UUID(t["technician_id"]): set(t["supported_appliances"])
        for t in seed["technicians"] if t["active"]
    }
    retriever = KnowledgeRetriever.from_fixture(embeddings)
    for case in cases:
        async def exercise(local, repo, store):
            ports = ApplicationServices(local, clock)
            async with persistent_service(
                local, TrustGuard(), extractor, retriever, clock, skills
            ) as service:
                ports.service = service
                app = create_app(graph=ports, schedule_reader=ports, clock=clock,
                                 health_check=ports.health)
                app.state.services = ports
                result = await capture["capture"](
                    case, local, repo, store, app=app, live=extractor.live_enabled
                )
                print(case["id"], result["status"], result["postgres"]["reason"],
                      "audit", result["mongo"]["audit_revision"])

        await capture["foundation"]["run_group"](exercise, settings)


async def run(settings, action, evaluate, *, transport=None):
    if settings.langsmith_tracing or not settings.live_enabled:
        raise ValueError("Live enablement and disabled tracing required.")
    if (settings.gemini_model, settings.embedding_model) != (CHAT, EMBED):
        raise ValueError("Unapproved model IDs.")
    secret = settings.effective_google_api_key()
    if not secret:
        raise ValueError("Google credentials missing.")
    key = secret.get_secret_value()
    budget = Budget(action)
    sync = httpx.Client(transport=transport, event_hooks={"request": [budget.check]})
    asynchronous = httpx.AsyncClient(
        transport=transport, event_hooks={"request": [budget.check_async]}
    )
    options = types.HttpOptions(
        timeout=10000, retry_options=types.HttpRetryOptions(attempts=1),
        httpx_client=sync, httpx_async_client=asynchronous,
    )
    client = genai.Client(api_key=key, vertexai=False, http_options=options)
    try:
        if action == "models":
            for name, operation in ((CHAT, "generateContent"), (EMBED, "embedContent")):
                model = await client.aio.models.get(model=name)
                if model.name != f"models/{name}" or operation not in model.supported_actions:
                    raise ValueError("Model unavailable.")
                print(name, model.version, operation)
        else:
            extractor = GeminiExtractor.from_settings(
                settings, chain=MeteredChain(client, key, budget)
            )
            adapter = GoogleGenerativeAIEmbeddings(model=EMBED, google_api_key=key)
            adapter.client = client
            embeddings = GeminiEmbeddingsAdapter.from_settings(settings, client=adapter)
            if action == "workflow":
                await workflow(settings, extractor, embeddings)
            else:
                await evaluate(action, extractor, embeddings)
        if budget.failed or budget.sent != budget.limits:
            raise ValueError("Incomplete or failed provider sequence.")
    finally:
        print("Requests", dict(budget.sent))
        await client.aio.aclose()
        client.close()
