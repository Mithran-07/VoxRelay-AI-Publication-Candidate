"""A43 bilingual extraction & retrieval calibration evaluation suites (offline + gated live).

Live provider tests are skipped automatically unless BOTH:
  - VOXRELAY_LIVE_ENABLED=true
  - GOOGLE_API_KEY (or GEMINI_API_KEY) is populated in the local environment.

Never fabricates live model scores. Run live (ONLY after explicit owner authorization):
  VOXRELAY_LIVE_ENABLED=true uv run --locked pytest -v 03-implementation/tests/test_live.py
"""

from __future__ import annotations

import json
import os
import pathlib
from datetime import date, datetime
from typing import Any

import pytest

from voxrelay.clock import IST
from voxrelay.contracts import DetailContext, DetailExtraction, Language
from voxrelay.gemini import (
    PRIMARY_CHAT_MODEL,
    GeminiExtractor,
    list_available_gemini_models,
)
from voxrelay.rag import (
    PRIMARY_EMBEDDING_MODEL,
    GeminiEmbeddingsAdapter,
    KnowledgeRetriever,
    calibrate_retrieval,
)

FIXTURES_DIR = pathlib.Path(__file__).resolve().parents[1] / "fixtures"
EVAL_PATH = FIXTURES_DIR / "evaluation.json"
CAL_PATH = FIXTURES_DIR / "calibration.json"


def _live_authorized() -> bool:
    enabled = os.environ.get("VOXRELAY_LIVE_ENABLED", "").strip().lower() in ("1", "true", "yes")
    has_key = bool(
        os.environ.get("GOOGLE_API_KEY", "").strip()
        or os.environ.get("GEMINI_API_KEY", "").strip()
    )
    return enabled and has_key


def _effective_key() -> str:
    return (
        os.environ.get("GOOGLE_API_KEY", "").strip()
        or os.environ.get("GEMINI_API_KEY", "").strip()
    )


def score_extraction_case(extracted: DetailExtraction, expected: dict[str, Any]) -> list[str]:
    """Return list of field mismatch labels for one bilingual evaluation case."""
    mismatches: list[str] = []
    data = extracted.model_dump(mode="json")
    for field_name, exp_val in expected.items():
        if data.get(field_name) != exp_val:
            mismatches.append(f"{field_name}: got={data.get(field_name)!r} expected={exp_val!r}")
    return mismatches


def test_offline_evaluation_and_calibration_fixtures_are_complete_and_honest() -> None:
    eval_data = json.loads(EVAL_PATH.read_text(encoding="utf-8"))
    cal_data = json.loads(CAL_PATH.read_text(encoding="utf-8"))

    assert eval_data["metadata"]["status"] == "offline_fixture_live_unexecuted"
    assert len(eval_data["cases"]) == 15
    assert cal_data["metadata"]["live_scores_recorded"] is False
    assert len(cal_data["queries"]) == 12

    # Ensure every expected fixture label satisfies DetailExtraction's 12-field consistency rules
    for case in eval_data["cases"]:
        exp = case["expected"]
        opt_out = case["category"] == "do_not_call"
        probe = {
            "appliance_type": exp["appliance_type"],
            "appliance_problem": None,
            "address_landmark": None,
            "preferred_slot_raw": "explicit" if exp["preferred_slot_iso"] else None,
            "preferred_slot_iso": exp["preferred_slot_iso"],
            "intent_signal": exp["intent_signal"],
            "is_ambiguous_time": exp["is_ambiguous_time"],
            "is_urgent_safety_hazard": exp["is_urgent_safety_hazard"],
            "opt_out_detected": opt_out,
            "hazard_type": exp["hazard_type"],
            "customer_question": exp["customer_question"],
            "detected_language": exp["detected_language"],
        }
        parsed = DetailExtraction.model_validate_json(json.dumps(probe))
        assert score_extraction_case(parsed, exp) == []


def test_scoring_helper_detects_mismatches() -> None:
    probe = DetailExtraction.model_validate_json(
        json.dumps(
            {
                "appliance_type": "ac",
                "appliance_problem": None,
                "address_landmark": None,
                "preferred_slot_raw": None,
                "preferred_slot_iso": None,
                "intent_signal": "unclear",
                "is_ambiguous_time": False,
                "is_urgent_safety_hazard": False,
                "opt_out_detected": False,
                "hazard_type": None,
                "customer_question": None,
                "detected_language": "en",
            }
        )
    )
    errs = score_extraction_case(probe, {"intent_signal": "confirm_consistent", "appliance_type": "ac"})
    assert len(errs) == 1 and "intent_signal" in errs[0]


@pytest.mark.skipif(not _live_authorized(), reason="Live Gemini calls disabled or GOOGLE_API_KEY unset")
def test_live_gemini_models_list() -> None:
    models = list_available_gemini_models(api_key=_effective_key())
    assert len(models) > 0
    chat_model = os.environ.get("GEMINI_MODEL", PRIMARY_CHAT_MODEL).strip() or PRIMARY_CHAT_MODEL
    emb_model = os.environ.get("EMBEDDING_MODEL", PRIMARY_EMBEDDING_MODEL).strip() or PRIMARY_EMBEDDING_MODEL
    assert any(chat_model in m for m in models), f"{chat_model!r} absent from account models"
    assert any(emb_model in m for m in models), f"{emb_model!r} absent from account models"


@pytest.mark.skipif(not _live_authorized(), reason="Live Gemini calls disabled or GOOGLE_API_KEY unset")
async def test_live_bilingual_extraction_15_cases() -> None:
    eval_data = json.loads(EVAL_PATH.read_text(encoding="utf-8"))
    model_name = os.environ.get("GEMINI_MODEL", PRIMARY_CHAT_MODEL).strip() or PRIMARY_CHAT_MODEL
    extractor = GeminiExtractor(
        model_name=model_name,
        api_key=_effective_key(),
        live_enabled=True,
    )
    failures: list[str] = []
    for case in eval_data["cases"]:
        ctx = DetailContext(
            key=case["key"],
            service_date=date.fromisoformat(eval_data["metadata"]["service_date"]),
            original_start=datetime.fromisoformat(case["original_start"]).astimezone(IST),
            language=Language(case["language"]),
        )
        extracted = await extractor.extract(case["text"], ctx)
        mismatches = score_extraction_case(extracted, case["expected"])
        if mismatches:
            failures.append(f"{case['case_id']}: {'; '.join(mismatches)}")
    assert not failures, f"Live bilingual eval failures ({len(failures)}/15): {failures}"


@pytest.mark.skipif(not _live_authorized(), reason="Live Gemini calls disabled or GOOGLE_API_KEY unset")
async def test_live_rag_calibration_12_queries() -> None:
    cal_data = json.loads(CAL_PATH.read_text(encoding="utf-8"))
    emb_model = os.environ.get("EMBEDDING_MODEL", PRIMARY_EMBEDDING_MODEL).strip() or PRIMARY_EMBEDDING_MODEL
    embeddings = GeminiEmbeddingsAdapter(
        model_name=emb_model,
        api_key=_effective_key(),
        live_enabled=True,
    )
    retriever = KnowledgeRetriever.from_fixture(embeddings)
    await retriever.build_index()

    outcomes = []
    for item in cal_data["queries"]:
        ans = await retriever.retrieve(item["query"], item["appliance"])
        outcomes.append((item["answerable"], ans, item["expected_fact_id"]))
    summary = calibrate_retrieval(outcomes)
    assert summary["correct"] == 12, f"Live calibration summary: {summary}"
