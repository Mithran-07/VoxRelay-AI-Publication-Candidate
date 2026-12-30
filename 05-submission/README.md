# 05-submission — VoxRelay AI Submission Package

> **Frozen implementation**: `8417ed9` (`03-implementation` tree `d525c5a958eaae7bd8888051d65860efde8b5c9b`).
> **Joint `CP8`**: `PASS_WITH_LIMITATIONS` ([ADR-014](../DECISIONS.md#adr-014--frozen-implementation-acceptance-with-external-provider-limitations)) · **Offline regression**: `304 passed, 3 skipped, 0 failed` · **Offline official scenarios**: `8/8 PASS` · **RAG calibration**: `12/12 PASS` · **Historical live `r3` (`17a4398`)**: `8/8 PASS` · **Frozen live `r4` (`8417ed9`)**: `5/8 PASS` (`TC03` cause unconfirmed, `TC07` double HTTP `503`, `TC08` `NOT_EXECUTED`).
> **`E102` / `CP10` LangSmith trace pair**: `PASS_WITH_LIMITATIONS` (2 private synthetic AWS root spans, `0` Gemini calls, `$0.00` spend, 14-day retention).
> **Demo video (`F111`) & final acceptance (`V112`)**: [Watch the 3-minute demonstration](https://drive.google.com/file/d/150MzB9j06YT3SjzUVT1_hr4KzWxDn7-Q/view?usp=share_link) (`demo-final.mp4`, `180 s`, `1920×1080`, `30 fps`, AAC `48 kHz`, `-16.0 LUFS`, `35` captions; technical conformance verified). Owner listening confirmation, timed rehearsal, LangSmith reviewer-access choice, and final `V112` review disposition remain pending.

| # | Deliverable | File | Status |
| --- | --- | --- | --- |
| 1 | README (architecture, setup, config, DB rationale, limits) | [README.md](../README.md) | Ready |
| 2 | One-page integration design (APIs, webhooks, DB mapping, failures) | [integration-design-1page.pdf](integration-design-1page.pdf) · [source `.md`](integration-design-1page.md) | Ready (1 A4 page, SHA-256 `1d5b0d76…`) |
| 3 | Three-agent LangGraph flow diagram (11 compiled nodes) | [agent-flow-diagram.md](agent-flow-diagram.md) | Ready |
| 4 | Ten valid bilingual JSONL examples (5 EN + 5 HI, no training) | [bilingual_extraction_10.jsonl](bilingual_extraction_10.jsonl) | Ready (10/10 valid) |
| 5 | 3-minute demo video storyboard & narration script | [demo-video-notes.md](demo-video-notes.md) | [Watch the 3-minute demonstration](https://drive.google.com/file/d/150MzB9j06YT3SjzUVT1_hr4KzWxDn7-Q/view?usp=share_link) (`180 s`, `1920×1080`, `30 fps`; technical QA passed, owner listening/rehearsal pending) |
| 6 | Official eight scenario results (`TC01`–`TC08`) | [test-case-results.md](test-case-results.md) | Ready (`8/8` offline, `8/8` live `r3`, `5/8` live `r4`) |
| 7 | PostgreSQL schema & tomorrow query evidence | [postgres-evidence.md](postgres-evidence.md) | Ready |
| 8 | MongoDB audit document & human-cases query evidence | [mongo-evidence.md](mongo-evidence.md) | Ready |
| 9 | LangSmith successful & failed trace record | [langsmith-traces.md](langsmith-traces.md) · [cp10-traces.txt](../04-verification/evidence/cp10-traces.txt) | Private root spans verified; reviewer access pending |
| 10 | 20-minute technical review preparation guide | [review-prep-20min.md](review-prep-20min.md) | Guide ready; rehearsal pending |
