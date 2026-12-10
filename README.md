# Night Watch API (Byte City AI Hackathon, Mission 01)

**Live base URL:** https://night-watch-api-production.up.railway.app (`GET /health`, `POST /decide`)

Real-time fraud rule engine for Byte City Bank. The service applies the bank's live rules, written in English, to every event of a night. It keeps the ledger exact and handles messy delivery: events that arrive out of order, twice, late, or never.

## Endpoints
- `GET /health` returns `{"status":"ok"}`
- `POST /decide` takes one event and returns one decision (Problem Statement §7 and §8)

## How it works
| Part | File | What it does |
|---|---|---|
| Validation | `engine.py` | Strict schema checks: `MALFORMED_JSON`, `MISSING_FIELD`, `INVALID_FIELD`, `UNKNOWN_TYPE`, `UNKNOWN_SESSION`, `UNKNOWN_ACCOUNT` |
| Ordering | `app.py` | Per-session reorder buffer. Waits `gap_timeout_ms` for a missing seq, gives it up, then answers `409 STALE_SEQ` for a late copy. Duplicates replay the first response; a changed payload gets `409 PAYLOAD_MISMATCH` |
| Bank pipeline | `app.py` | Money in, then freeze, funds, rules, hold capacity (per Dhaka hour), freeze action, apply. Holds reserve funds. Analyst verdicts release or capture holds and mark payees as fraudsters |
| Features | `engine.py` | Every keyword in the table is defined by one table-driven row (event types, key, window, filter, aggregate, include-current), computed over the night's history in seq order |
| Rule engine | `engine.py` | `all`/`any`/`not` trees with strict JSON typing. Missing facts make a leaf false. Priority order, ties broken by id. `stop` is honoured. The most severe matched decision wins |
| Rule compiler | `compiler.py` | An LLM translates each English rule into the exact condition tree. It is driven by a system prompt that holds the full keyword table and the desk's speaking conventions. The outcome words (decision, reason, freeze, stop) are parsed deterministically. Results are cached by text. Providers are hedged. Compiling continues in the background if a request's time budget runs out, so later events still use the real rule |

## Reliability design
- **Rules are only ever translated, never invented.** The outcome words (decision, reason, freeze, stop) are parsed deterministically. LLM output is rejected and the next provider tried if it uses an integer the text never says, drops a quoted value, or invents a keyword.
- **LLM capacity:** one batched call per ruleset, plus an exact-text cache and template reuse. Every compile starts the best Gemini and the best NIM at the same moment (NIM quota is plentiful). Then more providers join in tier order: Gemini 3 Flash, Gemini 3.5 Flash (3 keys each), NVIDIA NIM Nemotron-3-Ultra and Step-5 (2 keys each), then Nemotron-3-Ultra on OpenRouter. Flash-Lite is off by default because it produced valid-looking but wrong rules. Rate-limited providers cool down. Compiling is never answered with 422.
- **Never time out:** every waiting request keeps an 8 s budget. A money event waits for a pending compile only within that budget, and compiling continues in the background for the rest of the night.
- **Ordering:** waits `gap_timeout_ms` plus 1 s of slack for network jitter. This is safe because a lost event's late copy arrives at least 4 s after give-up.
- **Benchmarks:** `tests/bench_compile.py` with 33 desk-style corner cases (Gemini 3 Flash: 32/33 exact, and the miss is logically equivalent). `tests/test_edge.py` holds about 40 ledger, ordering and validation checks. `tests/load.py` runs concurrent nights with rushes.

## Run locally
```bash
pip install -r requirements.txt
export GEMINI_KEYS="key1,key2"          # comma-separated Gemini API keys
export OPENROUTER_KEY="..."             # optional fallback
uvicorn app:app --port 8000
python replay.py http://localhost:8000 Night_Watch_Night_0.json
```

## Configuration (environment variables)
`GEMINI_KEYS`, `GEMINI_MODELS`, `GEMINI_MODELS_LAST`, `NIM_KEYS`, `NIM_MODELS`, `OPENROUTER_KEY`, `OPENROUTER_MODELS`, `HEDGE_S`, `LLM_TIMEOUT_S`, `REQUEST_BUDGET_S`, `GAP_SLACK_S`, `KEEPALIVE_URL`. Keys are never committed.

## Tech stack
Python 3.12, FastAPI, Uvicorn and httpx. Runs as one process (a single worker, so ordering and the ledger stay in one place) with in-memory state per session. Hosted on Railway (Southeast Asia) with app sleeping off and a self-ping keepalive.

## AI tools used
- Runtime (rule translation only): Google Gemini 3 Flash / 3.5 Flash, NVIDIA NIM (Nemotron-3-Ultra, StepFun Step-5), and Nemotron-3-Ultra via OpenRouter.
- Development: Claude Code (Anthropic) as an AI coding assistant.

## Credits
FastAPI, Uvicorn and httpx (open source).
