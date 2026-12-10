# Night Watch API (Byte City AI Hackathon, Mission 01)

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

## Run locally
```bash
pip install -r requirements.txt
export GEMINI_KEYS="key1,key2"          # comma-separated Gemini API keys
export OPENROUTER_KEY="..."             # optional fallback
uvicorn app:app --port 8000
python replay.py http://localhost:8000 Night_Watch_Night_0.json
```

## Configuration (environment variables)
`GEMINI_KEYS`, `GEMINI_MODEL` (default `gemini-3.5-flash`), `OPENROUTER_KEY`, `OPENROUTER_MODELS`, `NIM_KEY`, `NIM_MODEL`, `HEDGE_S`, `KEEPALIVE_URL`. Keys are never committed.

## Tech stack
Python 3, FastAPI, Uvicorn, httpx. Runs as one process with in-memory state per session, hosted on Render.

## AI tools used
- Runtime: Google Gemini 3.5 Flash (rule compilation), with NVIDIA Nemotron through OpenRouter as a fallback.
- Development: Claude Code (Anthropic) as an AI coding assistant.

## Credits
FastAPI, Uvicorn and httpx (open source).
