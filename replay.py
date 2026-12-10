"""Replay a Night file against a running service the way the grader does, and diff every graded field.
usage: python replay.py BASE_URL night.json [night2.json ...]"""
import asyncio, json, sys, uuid
import httpx

GRADED = ("decision", "reason_codes", "matched_rules", "actions", "balance_after")


def diff(exp_status, exp, status, got):
    bad = []
    if status != exp_status:
        bad.append(f"status {status} != {exp_status}")
    if exp_status != 200:
        if got.get("error") != exp.get("error"):
            bad.append(f"error {got.get('error')} != {exp.get('error')}")
        return bad
    for k in GRADED:
        if exp.get(k) != got.get(k):
            bad.append(f"{k}: got {got.get(k)!r} want {exp.get(k)!r}")
    for k, v in (exp.get("facts") or {}).items():
        if (got.get("facts") or {}).get(k, "<absent>") != v:
            bad.append(f"facts[{k}]: got {(got.get('facts') or {}).get(k, '<absent>')!r} want {v!r}")
    return bad


async def run(base, path):
    night = json.load(open(path, encoding="utf-8"))
    sid = f"T-{uuid.uuid4().hex[:8]}"  # fresh session so the file can be replayed repeatedly
    dels = night["deliveries"]
    for d in dels:
        if isinstance(d["event"], dict) and "session_id" in d["event"]:
            d["event"]["session_id"] = sid
    fails, i = 0, 0
    async with httpx.AsyncClient(base_url=base, timeout=10) as c:
        while i < len(dels):
            d = dels[i]
            if d.get("wave") == "ooo":
                block = [x for x in dels[i:] if x.get("wave") == "ooo" and x.get("block") == d.get("block")]
                order = night["waves"][d.get("block", 0)].get("order") or [x["event"]["seq"] for x in block]
                by_seq = {x["event"]["seq"]: x for x in block}
                send = [by_seq[s] for s in order if s in by_seq]

                async def one(x, delay):
                    await asyncio.sleep(delay)
                    r = await c.post("/decide", content=json.dumps(x["event"]))
                    return x, r
                results = await asyncio.gather(*(one(x, 0.05 * k) for k, x in enumerate(send)))
                i += len(block)
            else:
                body = d["event"] if isinstance(d["event"], str) else json.dumps(d["event"])
                results = [(d, await c.post("/decide", content=body))]
                i += 1
            for x, r in results:
                try:
                    got = r.json()
                except ValueError:
                    got = {"_raw": r.text}
                bad = diff(x["status"], x["body"], r.status_code, got)
                seq = x["event"].get("seq") if isinstance(x["event"], dict) else "?"
                print(("FAIL" if bad else "ok  "), seq, x["event"].get("type") if isinstance(x["event"], dict) else "", "; ".join(bad))
                fails += bool(bad)
    print(f"{path}: {len(dels) - fails}/{len(dels)} deliveries match")
    return fails


if __name__ == "__main__":
    base = sys.argv[1]
    total = sum(asyncio.run(run(base, p)) for p in sys.argv[2:])
    sys.exit(1 if total else 0)
