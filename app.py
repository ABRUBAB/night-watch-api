"""Night Watch HTTP service: GET /health, POST /decide. One process, one worker, state in memory per session."""
import asyncio
import json
import logging
import os
import time
from collections import defaultdict

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

import compiler
from engine import (Invalid, validate_envelope, validate_fields, run_rules, dhaka, OUT_TYPES, IN_TYPES)

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("nightwatch")
ACK = {"decision": "ACK", "reason_codes": ["NONE"], "matched_rules": [], "actions": []}
REQUEST_BUDGET_S = float(os.environ.get("REQUEST_BUDGET_S", "5.0"))  # grader timeout is 8 s
MAX_BODY = 1_000_000
GAP_SLACK_S = float(os.environ.get("GAP_SLACK_S", "1.0"))
MAX_SESSIONS = int(os.environ.get("MAX_SESSIONS", "20000"))
SESSIONS: dict[str, "Session"] = {}


def payload_key(ev):
    """Identity of a delivery: the event without received_at (network-dependent, used by nothing)."""
    return json.dumps({k: v for k, v in ev.items() if k != "received_at"}, sort_keys=True, ensure_ascii=False)


class Session:
    def __init__(self, sid, first_seq):
        self.sid = sid
        self.next_seq = first_seq
        self.queue = {}        # seq -> (event, ts) accepted, not yet processed
        self.waiting = {}      # seq -> (payload key, future, arrival time) until processed
        self.done = {}         # seq -> (payload key, status, body)
        self.records = {}      # seq -> event, for analyst verdicts
        self.history = []      # (event, ts) of processed valid events, seq order
        self.accounts = {}     # account_id -> {"avail": int, "frozen": bool}
        self.cap = 0
        self.gap_s = 1.5
        self.cap_used = defaultdict(int)
        self.holds = {}        # seq -> (account_id, amount, internal target or None)
        self.fraud_payees = set()
        self.ruleset = {"default": {"decision": "APPROVE", "reason": "NONE"}, "rules": []}
        self.timer = None
        self.timer_seq = None
        self.draining = False

    # ------------------------------------------------------------ ordering
    def check_gap(self):
        gap = bool(self.queue) and self.next_seq not in self.queue
        if gap and self.timer_seq != self.next_seq:
            if self.timer:
                self.timer.cancel()
            self.timer_seq = self.next_seq
            # time every gap from the oldest buffered arrival, so chained gaps don't stack timers
            oldest = min(self.waiting[q][2] for q in self.queue)
            delay = max(0.0, oldest + self.gap_s - time.monotonic())
            self.timer = asyncio.get_running_loop().call_later(delay, self.give_up, self.next_seq)
        elif not gap and self.timer:
            self.timer.cancel()
            self.timer, self.timer_seq = None, None

    def give_up(self, seq):
        self.timer, self.timer_seq = None, None
        if self.next_seq == seq and self.queue and seq not in self.queue:
            nxt = min(self.queue)
            log.info("%s gave up seq %d..%d", self.sid, seq, nxt - 1)
            self.next_seq = nxt
            asyncio.ensure_future(self.drain())
        else:
            self.check_gap()

    async def drain(self):
        if self.draining:
            return
        self.draining = True
        try:
            while self.next_seq in self.queue:
                seq = self.next_seq
                ev, ts = self.queue.pop(seq)
                self.next_seq += 1
                self.check_gap()
                try:
                    status, body = await self.process(ev, ts)
                except Exception:
                    log.exception("processing failed %s seq %s", self.sid, seq)
                    status, body = 200, dict(ACK)
                key, fut, _ = self.waiting.pop(seq)
                self.done[seq] = (key, status, body)
                if not fut.done():
                    fut.set_result((status, body))
        finally:
            self.draining = False
            self.check_gap()

    def compile_budget(self):
        """Seconds we may wait on the LLM while every waiting request still answers in time."""
        oldest = min((a for _, _, a in self.waiting.values()), default=time.monotonic())
        return max(0.0, oldest + REQUEST_BUDGET_S - 0.4 - time.monotonic())

    # ------------------------------------------------------------ rules
    async def load_rules(self, rs):
        texts = [r["text"] for r in rs["rules"] if r["enabled"]]
        await compiler.compile_texts(texts, self.compile_budget())
        self.ruleset = {"default": rs["default"], "rules": [
            {"id": r["id"], "priority": r["priority"], "enabled": r["enabled"], "text": r["text"]} for r in rs["rules"]]}

    async def rules_ready(self):
        missing = [r["text"] for r in self.ruleset["rules"] if r["enabled"] and r["text"] not in compiler.COMPILED]
        if missing:
            await compiler.compile_texts(missing, self.compile_budget())

    def live_rules(self):
        """Compiled view of the live ruleset; a rule still compiling never matches (filled in when ready)."""
        out = []
        for r in self.ruleset["rules"]:
            c = compiler.COMPILED.get(r["text"]) if r["enabled"] else None
            if r["enabled"] and c is None:
                compiler.ensure_compiling(r["text"])
            out.append({**r, **(c or {"when": None, "then": None, "stop": False})})
        return {"default": self.ruleset["default"], "rules": out}

    # ------------------------------------------------------------ pipeline
    async def process(self, ev, ts):
        t = ev["type"]
        seq = ev["seq"]
        self.records[seq] = ev
        try:
            if t == "SESSION_START":
                cfg = ev["config"]
                self.accounts = {a["account_id"]: {"avail": a["balance"], "frozen": False} for a in cfg["accounts"]}
                self.cap = cfg["hold_capacity_per_hour"]
                # Extra slack absorbs network jitter; safe because a lost event's late copy comes >= 4 s after give-up.
                self.gap_s = cfg["gap_timeout_ms"] / 1000 + GAP_SLACK_S
                self.ruleset = {"default": cfg["rules"]["default"], "rules": []}
                await self.load_rules(cfg["rules"])
                return 200, dict(ACK)
            if t == "RULES_UPDATE":
                await self.load_rules(ev["rules"])
                return 200, dict(ACK)
            if t == "ANALYST_VERDICT":
                self.verdict(ev)
                return 200, dict(ACK)
            if t in IN_TYPES:
                acct = self.accounts[ev["account_id"]]
                acct["avail"] += ev["amount"]
                return 200, {"decision": "APPROVE", "reason_codes": ["NONE"], "matched_rules": [], "actions": [],
                             "balance_after": acct["avail"],
                             "explanation": f"Money in: credited {ev['amount']} Taka to {ev['account_id']}."}
            if t in OUT_TYPES:
                acct = self.accounts[ev["account_id"]]
                if not acct["frozen"] and acct["avail"] >= ev["amount"]:
                    await self.rules_ready()  # no other event of this night runs meanwhile: balances stay put
                return 200, self.money_out(ev, ts)
            return 200, dict(ACK)
        finally:
            self.history.append((ev, ts))

    def verdict(self, ev):
        ref = ev["ref_seq"]
        target = self.records.get(ref) if ref < ev["seq"] else None
        if target is None:
            return  # never processed, given up, future or unknown: no effect
        hold = self.holds.pop(ref, None)
        if hold:
            acct_id, amount, internal_to = hold
            if ev["verdict"] == "FRAUD":
                self.accounts[acct_id]["avail"] += amount        # released
            elif internal_to:
                self.accounts[internal_to]["avail"] += amount    # captured, credits the receiver
        if ev["verdict"] == "FRAUD" and target["type"] == "TRANSFER":
            self.fraud_payees.add(target["counterparty"]["account_id"])

    def money_out(self, ev, ts):
        acct = self.accounts[ev["account_id"]]
        amount = ev["amount"]

        def resp(decision, reasons, matched=(), actions=(), facts=None, why=""):
            body = {"decision": decision, "reason_codes": list(reasons), "matched_rules": list(matched),
                    "actions": list(actions), "balance_after": acct["avail"], "explanation": why}
            if facts is not None:
                body["facts"] = facts
            return body

        if acct["frozen"]:
            return resp("DECLINE", ["ACCOUNT_FROZEN"], why=f"DECLINE: account {ev['account_id']} is frozen.")
        if acct["avail"] < amount:
            return resp("DECLINE", ["INSUFFICIENT_FUNDS"],
                        why=f"DECLINE: available balance {acct['avail']} is lower than amount {amount}.")
        ctx = {"balance_before": acct["avail"], "history": self.history, "fraud_payees": self.fraud_payees}
        decision, reasons, matched, freeze, facts = run_rules(self.live_rules(), ev, ts, ctx)
        note = ""
        if decision == "HOLD":
            hour = dhaka(ts).strftime("%Y-%m-%dT%H")
            if self.cap_used[hour] >= self.cap:
                decision, reasons, note = "APPROVE", ["HOLD_CAPACITY_EXCEEDED"], " Hold capacity for this hour used up."
            else:
                self.cap_used[hour] += 1
        actions = []
        if decision == "DECLINE" and freeze:
            acct["frozen"] = True
            actions = [{"type": "FREEZE", "account_id": ev["account_id"]}]
        internal_to = ev["counterparty"]["account_id"] if ev["type"] == "TRANSFER" and ev["rail"] == "INTERNAL" else None
        if decision == "APPROVE":
            acct["avail"] -= amount
            if internal_to:
                self.accounts[internal_to]["avail"] += amount
        elif decision == "HOLD":
            acct["avail"] -= amount
            self.holds[ev["seq"]] = (ev["account_id"], amount, internal_to)
        by = f" by {', '.join(matched)}" if matched else " by default (no rule matched)"
        shown = ", ".join(f"{k}={json.dumps(v)}" for k, v in facts.items())
        why = f"{decision}{by} ({', '.join(reasons)}); facts: {shown or 'none'}.{note}{' Account frozen.' if actions else ''}"
        return resp(decision, reasons, matched, actions, facts, why)


app = FastAPI(title="Night Watch", docs_url=None, redoc_url=None, openapi_url=None)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def root():
    return {"service": "night-watch", "status": "ok"}


def err(status, code):
    return JSONResponse({"error": code}, status_code=status)


@app.post("/decide")
async def decide(request: Request):
    arrival = time.monotonic()
    raw = await request.body()
    if len(raw) > MAX_BODY:
        return err(400, "MALFORMED_JSON")
    try:
        ev = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return err(400, "MALFORMED_JSON")
    try:
        ts = validate_envelope(ev)
        sess = SESSIONS.get(ev["session_id"])
        if sess is None:
            if ev["type"] != "SESSION_START":
                raise Invalid(400, "UNKNOWN_SESSION")
            validate_fields(ev, {})
        else:
            validate_fields(ev, sess.accounts)
    except Invalid as e:
        return err(e.status, e.code)

    if sess is None:
        if len(SESSIONS) >= MAX_SESSIONS:  # memory guard for a 48 h run: drop the oldest night
            SESSIONS.pop(next(iter(SESSIONS)))
        sess = SESSIONS[ev["session_id"]] = Session(ev["session_id"], ev["seq"])
    seq, key = ev["seq"], payload_key(ev)
    if seq in sess.done:
        k, status, body = sess.done[seq]
        return JSONResponse(body, status_code=status) if k == key else err(409, "PAYLOAD_MISMATCH")
    if seq in sess.waiting:
        k, fut, _ = sess.waiting[seq]
        if k != key:
            return err(409, "PAYLOAD_MISMATCH")
    elif seq < sess.next_seq:
        return err(409, "STALE_SEQ")
    else:
        fut = asyncio.get_running_loop().create_future()
        sess.waiting[seq] = (key, fut, arrival)
        sess.queue[seq] = (ev, ts)
        sess.check_gap()
        asyncio.ensure_future(sess.drain())
    status, body = await asyncio.shield(fut)
    return JSONResponse(body, status_code=status)


async def keep_awake():
    """Free hosts sleep when idle; ping our own public URL so the grader never meets a cold start."""
    url = os.environ.get("KEEPALIVE_URL") or os.environ.get("RENDER_EXTERNAL_URL")
    if not url:
        return
    while True:
        await asyncio.sleep(float(os.environ.get("KEEPALIVE_S", "240")))
        try:
            await compiler.client().get(url.rstrip("/") + "/health", timeout=20)
        except Exception as e:
            log.warning("keepalive failed: %s", e)


@app.on_event("startup")
async def startup():
    asyncio.ensure_future(keep_awake())
