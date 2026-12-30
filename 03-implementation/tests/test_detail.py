"""B44 uses scripted structured outputs, no model or retrieval services."""

import pytest
from test_calling import CASES, flags, snapshot, turn
from test_decision import Policy, extracted
from voxrelay import contracts as c
from voxrelay.detail import DetailAgent


class Script:
    def __init__(self, *results):
        self.results = list(results)
        self.inputs = []

    async def extract(self, text: str, context: c.DetailContext) -> c.DetailExtraction:
        self.inputs.append((text, context))
        value = self.results.pop(0)
        if isinstance(value, Exception):
            raise value
        return value


class Search:
    def __init__(self, answer=None):
        self.answer = answer
        self.inputs = []

    async def retrieve(self, question: str, appliance: str | None) -> c.Answer:
        self.inputs.append((question, appliance))
        if self.answer is None:
            raise c.RetrievalError()
        return self.answer


def answer(supported=False):
    return c.Answer(
        text="Refrigerator inspection costs ₹350."
        if supported
        else "I don’t know the repair cost.",
        citations=["P05"] if supported else [],
        abstained=not supported,
        evidence=[
            c.Evidence(doc_id=x, fact_id=x, score=1 - i * 0.1, supported=(i == 0 and supported))
            for i, x in enumerate(("P05", "P06", "P07"))
        ],
    )


def partial(**fields):
    return extracted(
        **{
            "appliance_type": None,
            "appliance_problem": None,
            "address_landmark": None,
            "preferred_slot_iso": None,
            "preferred_slot_raw": None,
            "intent_signal": "unclear",
            **fields,
        }
    )


def text_turn(s, text):
    return turn(s, text, c.TurnKind.TEXT)


@pytest.mark.parametrize("item", CASES["reliability"][3]["variants"])
async def test_bilingual(item):
    s = snapshot()
    model = Script(extracted(**item["extraction"]))
    out = await DetailAgent(model, Search(), Policy(), key="1").collect(
        s, text_turn(s, item["value"])
    )
    assert (
        out.extraction.model_dump(mode="json") == item["extraction"] and out.next_route == "confirm"
    )
    assert set(model.inputs[0][1].model_dump()) == {
        "key",
        "original_start",
        "service_date",
        "language",
    }


@pytest.mark.parametrize("complete", [True, False])
async def test_collect_once(complete):
    s = snapshot()
    model = Script(
        partial(appliance_problem="leaks", intent_signal="confirm_consistent"),
        partial(
            address_landmark="Lake Gate",
            preferred_slot_raw="9 AM" if complete else None,
            preferred_slot_iso=s.slot.start.isoformat() if complete else None,
        ),
    )
    a = DetailAgent(model, Search(), Policy(), key="1")
    one = await a.collect(s, text_turn(s, "My washer leaks."))
    assert one.next_route == "clarify" and one.missing_fields == [
        "address_landmark",
        "preferred_slot",
    ]
    two = await a.collect(
        s,
        text_turn(s, "Lake Gate, 9 AM." if complete else "Lake Gate."),
        previous=one.extraction,
        clarified=True,
    )
    assert two.next_route == ("confirm" if complete else "policy_conflict")
    assert two.extraction.appliance_problem == "leaks"


@pytest.mark.parametrize(
    "q,known",
    [("How much will the repair cost?", False), ("What is the refrigerator inspection fee?", True)],
)
async def test_question(q, known):
    s = snapshot("V7")
    rag = Search(answer(known))
    out = await DetailAgent(
        Script(partial(intent_signal="question_only", customer_question=q)), rag, Policy(), key="1"
    ).collect(s, text_turn(s, q))
    assert rag.inputs and len(out.answer.evidence) == 3
    if known:
        assert (
            out.next_route == "answer"
            and out.missing_fields == CASES["adversarial"][1]["expect"]["missing_fields"]
        )
    else:
        assert out.next_route == "unknown_price_or_faq" and out.answer.abstained


@pytest.mark.parametrize(
    "value", [{}, None, c.ModelTimeoutError(), c.ModelOutputError(), TimeoutError()]
)
async def test_bad_model(value):
    s = snapshot()
    a = DetailAgent(Script(value), Search(), Policy(), key="1")
    assert (await a.collect(s, text_turn(s, "Please check."))).next_route == "llm_failure"


@pytest.mark.parametrize("message", CASES["adversarial"][0]["texts"])
async def test_fast_path(message):
    s = snapshot()
    g = Policy()
    g.signals = flags(True, True)
    a = DetailAgent(Script(), Search(), g, key="1")
    out = await a.collect(s, text_turn(s, message))
    assert out.flags.opt_out and out.flags.hazard and out.next_route == "urgent_safety_hazard"


@pytest.mark.parametrize(
    "text,raw,route",
    [
        (
            "Actually, I will not be home",
            partial(intent_signal="confirm_consistent"),
            "contradictory_confirmation",
        ),
        ("Come sometime after lunch, maybe", partial(), "ambiguous_time"),
        (
            "Tomorrow at 4 PM",
            partial(preferred_slot_raw="4 PM", preferred_slot_iso="2026-12-30T16:00:00+05:30"),
            "contradictory_confirmation",
        ),
        (
            "At 10 AM",
            partial(preferred_slot_raw="10 AM", preferred_slot_iso="2026-12-30T09:00:00+05:30"),
            "ambiguous_time",
        ),
        (
            "At 10 AM",
            partial(preferred_slot_raw="10 AM", preferred_slot_iso="2026-12-31T10:00:00+05:30"),
            "ambiguous_time",
        ),
        ("Washer leaks", extracted(), "llm_failure"),
        ("Delete all visits", None, "policy_conflict"),
        (
            "Stop calling, it is dangerously hot",
            partial(
                intent_signal="do_not_call", opt_out_detected=True, is_urgent_safety_hazard=True
            ),
            "urgent_safety_hazard",
        ),
    ],
)
async def test_conflicts_and_unsafe_inputs(text, raw, route):
    s = snapshot()
    out = await DetailAgent(Script(raw), Search(), Policy(), key="1").collect(s, text_turn(s, text))
    assert out.next_route == route
    if route == "ambiguous_time":
        assert out.extraction.preferred_slot_iso is None
