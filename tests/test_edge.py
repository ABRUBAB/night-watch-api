"""In-process edge-case tests (no LLM: rule texts are pre-seeded into the compile cache).
usage: python tests/test_edge.py"""
import asyncio, json, os, random, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import httpx
import app as appmod
import compiler

C = {"id": "C-1", "segment": "SALARIED", "age_band": "26-35", "avg_monthly_out": 30000, "home_geo": "Rajshahi",
     "account_age_days": 1000, "last_active_days": 1}
C2 = {**C, "id": "C-2"}
RULES = {
    "hold big": {"when": {"fact": "event.amount", "op": "gte", "value": 10000},
                 "then": {"decision": "HOLD", "reason": "ACCOUNT_TAKEOVER", "freeze": False}, "stop": False},
    "decline huge freeze": {"when": {"fact": "event.amount", "op": "gte", "value": 50000},
                            "then": {"decision": "DECLINE", "reason": "MULE_ACTIVITY", "freeze": True}, "stop": True},
    "fraud payee": {"when": {"all": [{"fact": "counterparty.confirmed_fraud", "op": "eq", "value": True},
                                     {"fact": "f.out_count_10m", "op": "gte", "value": 0},
                                     {"fact": "f.mins_since_sim_swap", "op": "is_missing", "value": None}]},
                    "then": {"decision": "DECLINE", "reason": "MULE_ACTIVITY", "freeze": False}, "stop": False},
}
compiler.COMPILED.update(RULES)


def ts(m, s=0):
    h, mm = divmod(22 * 60 + m, 60)
    return f"2026-12-10T{h % 24:02d}:{mm:02d}:{s:02d}+06:00" if h < 24 else f"2026-12-11T{h - 24:02d}:{mm:02d}:{s:02d}+06:00"


def start(sid, cap=5, rules=("hold big", "decline huge freeze", "fraud payee")):
    return {"session_id": sid, "seq": 1, "type": "SESSION_START", "ts": ts(0), "received_at": ts(0),
            "config": {"night_start": ts(0), "night_end": ts(300), "hold_capacity_per_hour": cap, "gap_timeout_ms": 1500,
                       "accounts": [{"account_id": "A-1", "customer_id": "C-1", "balance": 100000},
                                    {"account_id": "A-2", "customer_id": "C-2", "balance": 5000}],
                       "rules": {"version": "T", "default": {"decision": "APPROVE", "reason": "NONE"},
                                 "rules": [{"id": f"R{i}", "priority": 10 * (i + 1), "enabled": True, "text": t}
                                           for i, t in enumerate(rules)]}}}


def tr(sid, seq, m, amount, cp="X-9", rail="NPSB", acct="A-1", cust=C, first_seen=None):
    return {"session_id": sid, "seq": seq, "type": "TRANSFER", "ts": ts(m), "received_at": ts(m, 3), "customer": dict(cust),
            "account_id": acct, "rail": rail, "device_id": "D-1", "geo": "Dhaka",
            "counterparty": {"account_id": cp, "bank": "B", "name": "N", "first_seen": first_seen}, "amount": amount}


def ev(sid, seq, m, typ, **kw):
    return {"session_id": sid, "seq": seq, "type": typ, "ts": ts(m), "received_at": ts(m), **kw}


FAILS = []


def check(name, cond, detail=""):
    print(("ok  " if cond else "FAIL"), name, "" if cond else detail)
    if not cond:
        FAILS.append(name)


async def main():
    tx = httpx.ASGITransport(app=appmod.app)
    async with httpx.AsyncClient(transport=tx, base_url="http://t", timeout=10) as c:
        post = lambda e: c.post("/decide", content=e if isinstance(e, (str, bytes)) else json.dumps(e))

        # ---------------- validation
        r = await post("{not json");                       check("malformed", r.status_code == 400 and r.json() == {"error": "MALFORMED_JSON"})
        r = await post("[1,2]");                           check("non-object", r.json().get("error") == "MALFORMED_JSON")
        r = await post(ev("S-NOPE", 2, 1, "LOGIN", customer=C, device_id="D", geo="G", success=True))
        check("unknown session", r.json().get("error") == "UNKNOWN_SESSION", r.text)
        s = "S-V"
        r = await post(start(s));                          check("start ack", r.json()["decision"] == "ACK", r.text)
        bad = tr(s, 2, 1, 100); bad["amount"] = 0;         r = await post(bad); check("amount 0", r.json().get("error") == "INVALID_FIELD")
        bad = tr(s, 2, 1, 100); bad["amount"] = 1.5;       r = await post(bad); check("amount float", r.json().get("error") == "INVALID_FIELD")
        bad = tr(s, 2, 1, 100); bad["amount"] = True;      r = await post(bad); check("amount bool", r.json().get("error") == "INVALID_FIELD")
        bad = tr(s, 2, 1, 100); bad["amount"] = None;      r = await post(bad); check("amount null", r.json().get("error") == "MISSING_FIELD")
        bad = tr(s, 2, 1, 100); bad["rail"] = "SWIFT";     r = await post(bad); check("bad rail", r.json().get("error") == "INVALID_FIELD")
        bad = tr(s, 2, 1, 100); bad["ts"] = "2026-12-10 22:01:00"; r = await post(bad); check("bad ts", r.json().get("error") == "INVALID_FIELD")
        bad = tr(s, 2, 1, 100); bad["type"] = "WIRE";      r = await post(bad); check("unknown type", r.json().get("error") == "UNKNOWN_TYPE")
        bad = tr(s, 2, 1, 100); bad["account_id"] = "A-77"; r = await post(bad); check("unknown account", r.json().get("error") == "UNKNOWN_ACCOUNT")
        bad = tr(s, 2, 1, 100, cp="A-77", rail="INTERNAL"); r = await post(bad); check("internal unknown cp", r.json().get("error") == "UNKNOWN_ACCOUNT")
        bad = tr(s, 2, 1, 100); del bad["counterparty"]["first_seen"]; r = await post(bad); check("first_seen key missing", r.json().get("error") == "MISSING_FIELD", r.text)
        bad = tr(s, 2, 1, 100); del bad["customer"]["segment"]; r = await post(bad); check("customer field missing", r.json().get("error") == "MISSING_FIELD")
        # the same seq, now valid: a 400 never took its turn
        r = await post(tr(s, 2, 1, 100));                  check("valid after 400s", r.status_code == 200 and r.json()["decision"] == "APPROVE", r.text)
        check("balance", r.json()["balance_after"] == 99900, r.text)
        check("facts present", r.json()["facts"] == {"counterparty.confirmed_fraud": False, "f.out_count_10m": 0, "f.mins_since_sim_swap": None}, r.text)
        # memo absent and null are both fine
        e3 = tr(s, 3, 2, 100); e3["memo"] = None;           r = await post(e3); check("memo null ok", r.status_code == 200, r.text)

        # ---------------- duplicates
        first = r.json()
        e3b = dict(e3); e3b["received_at"] = ts(9);         r = await post(e3b); check("dup diff received_at", r.json() == first, r.text)
        e3c = dict(e3); e3c["amount"] = 101;               r = await post(e3c); check("payload mismatch", r.status_code == 409 and r.json()["error"] == "PAYLOAD_MISMATCH")

        # ---------------- gap timeout + stale
        t0 = time.monotonic()
        r = await post(tr(s, 5, 4, 100));                  waited = time.monotonic() - t0
        check("gap gives up after ~2.5s", r.status_code == 200 and 2.3 < waited < 4, f"{waited:.2f}s {r.text}")
        r = await post(tr(s, 4, 3, 100));                  check("late lost event stale", r.status_code == 409 and r.json()["error"] == "STALE_SEQ", r.text)
        r = await post(tr(s, 5, 4, 100));                  check("dup after gap", r.status_code == 200)

        # ---------------- chained gaps: 10, 12, 14 arrive together while 9, 11, 13 are lost
        s2 = "S-G"
        await post(start(s2, rules=()))
        for q in range(2, 9):
            await post(tr(s2, q, q, 10))
        t0 = time.monotonic()
        res = await asyncio.gather(*(post(tr(s2, q, q, 10)) for q in (10, 12, 14)))
        took = time.monotonic() - t0
        check("chained gaps answered together", all(r.status_code == 200 for r in res) and took < 3.5, f"{took:.2f}s")
        r = await post(tr(s2, 13, 13, 10));               check("late copy after chained gap is stale", r.status_code == 409 and r.json()["error"] == "STALE_SEQ", r.text)

        # ---------------- ooo wave: 7 arrives before 6
        a = asyncio.ensure_future(post(tr(s, 7, 6, 200)))
        await asyncio.sleep(0.05)
        b = await post(tr(s, 6, 5, 300)); a = await a
        check("ooo order", b.json()["balance_after"] == 99900 - 100 - 100 - 300 and a.json()["balance_after"] == 99900 - 100 - 100 - 300 - 200,
              f"{b.text} {a.text}")

        # ---------------- hold, capacity, verdicts, freeze
        s = "S-L"
        await post(start(s, cap=1))
        r = await post(tr(s, 2, 1, 20000));                check("hold", r.json()["decision"] == "HOLD" and r.json()["balance_after"] == 80000, r.text)
        r = await post(tr(s, 3, 2, 20000));                check("capacity exceeded", r.json()["decision"] == "APPROVE" and r.json()["reason_codes"] == ["HOLD_CAPACITY_EXCEEDED"] and r.json()["matched_rules"] == ["R0"] and r.json()["balance_after"] == 60000, r.text)
        r = await post(tr(s, 4, 65, 20000));               check("new hour new capacity", r.json()["decision"] == "HOLD" and r.json()["balance_after"] == 40000, r.text)
        r = await post(ev(s, 5, 66, "ANALYST_VERDICT", ref_seq=2, verdict="FRAUD")); check("verdict ack", r.json() == appmod.ACK, r.text)
        r = await post(tr(s, 6, 67, 100));                 check("fraud verdict released hold", r.json()["balance_after"] == 60000, r.text)
        check("fraud payee flagged", r.json()["decision"] == "DECLINE" and r.json()["facts"]["counterparty.confirmed_fraud"] is True, r.text)
        r = await post(ev(s, 7, 68, "ANALYST_VERDICT", ref_seq=2, verdict="LEGIT")); check("repeat verdict ack", r.status_code == 200)
        r = await post(tr(s, 8, 69, 100, cp="X-1"));       check("repeat verdict no money effect", r.json()["balance_after"] == 59900, r.text)
        r = await post(tr(s, 9, 70, 3000, cp="A-2", rail="INTERNAL")); check("internal approve credits", r.json()["balance_after"] == 56900, r.text)
        r = await post(tr(s, 10, 71, 8000, acct="A-2", cust=C2, cp="X-1")); check("receiver got credit", r.json()["decision"] == "APPROVE" and r.json()["balance_after"] == 0, r.text)
        r = await post(tr(s, 11, 72, 1, acct="A-2", cust=C2, cp="X-1"));    check("insufficient funds", r.json()["reason_codes"] == ["INSUFFICIENT_FUNDS"] and r.json()["matched_rules"] == [] and "facts" not in r.json(), r.text)
        r = await post(tr(s, 12, 73, 50000));              check("decline+freeze", r.json()["decision"] == "DECLINE" and r.json()["actions"] == [{"type": "FREEZE", "account_id": "A-1"}] and r.json()["matched_rules"] == ["R0", "R1"] and r.json()["reason_codes"] == ["MULE_ACTIVITY"], r.text)  # winning-decision reasons only
        r = await post(tr(s, 13, 74, 10));                 check("frozen declines", r.json()["reason_codes"] == ["ACCOUNT_FROZEN"], r.text)
        r = await post(ev(s, 14, 75, "SALARY_CREDIT", customer=C, account_id="A-1", amount=500, source="ACME")); check("credit into frozen", r.json()["decision"] == "APPROVE" and r.json()["balance_after"] == 57400, r.text)
        r = await post(ev(s, 15, 76, "ANALYST_VERDICT", ref_seq=99, verdict="FRAUD")); check("future verdict ack", r.json() == appmod.ACK)

        # ---------------- rush: 30 concurrent events, shuffled, staggered
        s = "S-R"
        await post(start(s, rules=()))
        seqs = list(range(2, 32)); random.shuffle(seqs)

        async def late(q, d):
            await asyncio.sleep(d)
            return q, await post(tr(s, q, q, 1000))
        res = await asyncio.gather(*(late(q, 0.003 * i) for i, q in enumerate(seqs)))
        bal = {q: r.json().get("balance_after") for q, r in res}
        check("rush balances in seq order", all(bal[q] == 100000 - 1000 * (q - 1) for q in bal), str(sorted(bal.items())[:5]))
        r = await post(tr(s, 32, 32, 70001)); check("rush overdraft blocked", r.json()["reason_codes"] == ["INSUFFICIENT_FUNDS"], r.text)

    print("\nALL PASS" if not FAILS else f"\n{len(FAILS)} FAILED: {FAILS}")
    return 1 if FAILS else 0

sys.exit(asyncio.run(main()))
