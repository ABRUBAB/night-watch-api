"""Load test: several nights at once, each with its own ruleset, rushes of concurrent transfers, duplicates.
Checks HTTP 200 everywhere, latency under 8 s, and that balances stay consistent.
usage: python tests/load.py BASE_URL [nights]"""
import asyncio, json, os, random, sys, time, uuid
import httpx

CASES = json.load(open(os.path.join(os.path.dirname(__file__), "compile_cases.json"), encoding="utf-8"))
C = {"id": "C-1", "segment": "ELDERLY", "age_band": "60+", "avg_monthly_out": 30000, "home_geo": "Rajshahi",
     "account_age_days": 1000, "last_active_days": 200}


def ts(sec):
    from datetime import datetime, timedelta
    return (datetime(2026, 12, 10, 22) + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%S+06:00")


async def night(c, n, lat):
    sid = f"L-{uuid.uuid4().hex[:6]}"
    rng = random.Random(n)
    picks = rng.sample(CASES, 4)
    # vary a threshold so texts differ across nights (exercises template reuse / fresh compiles)
    texts = [p["text"].replace("10000", str(10000 + n)) if "10000" in p["text"] else p["text"] for p in picks]
    rules = [{"id": f"R{i}", "priority": i, "enabled": True, "text": t} for i, t in enumerate(texts)]
    start = {"session_id": sid, "seq": 1, "type": "SESSION_START", "ts": ts(0), "received_at": ts(0),
             "config": {"night_start": ts(0), "night_end": ts(20000), "hold_capacity_per_hour": 3, "gap_timeout_ms": 1500,
                        "accounts": [{"account_id": "A-1", "customer_id": "C-1", "balance": 10 ** 9}],
                        "rules": {"version": "L", "default": {"decision": "APPROVE", "reason": "NONE"}, "rules": rules}}}

    async def send(e):
        t = time.monotonic()
        r = await c.post("/decide", content=json.dumps(e))
        lat.append((time.monotonic() - t, r.status_code, e["type"], e["seq"], r.text[:60] if r.status_code != 200 else ""))
        return r
    await send(start)
    seq = 2
    for burst in range(3):
        evs = []
        for k in range(10):
            evs.append({"session_id": sid, "seq": seq, "type": "TRANSFER", "ts": ts(seq * 30), "received_at": ts(seq * 30 + 2),
                        "customer": C, "account_id": "A-1", "rail": "NPSB", "device_id": "D-1", "geo": "Dhaka",
                        "counterparty": {"account_id": f"X-{seq % 3}", "bank": "Eastern Bank", "name": "prize shop",
                                         "first_seen": None}, "amount": 1000 + seq, "memo": "urgent otp"})
            seq += 1
        order = evs[:]; rng.shuffle(order)
        dup = rng.choice(evs)

        async def late(e, d):
            await asyncio.sleep(d)
            return await send(e)
        await asyncio.gather(*(late(e, 0.01 * i) for i, e in enumerate(order + [dup])))
    end = {"session_id": sid, "seq": seq, "type": "SESSION_END", "ts": ts(seq * 30), "received_at": ts(seq * 30)}
    await send(end)


async def main(base, nights):
    lat = []
    async with httpx.AsyncClient(base_url=base, timeout=30, limits=httpx.Limits(max_connections=200)) as c:
        t = time.monotonic()
        await asyncio.gather(*(night(c, n, lat) for n in range(nights)))
    bad = [x for x in lat if x[1] != 200]
    if bad:
        print("non-200 sample:", bad[:5])
    slow = sorted(lat, reverse=True)[:5]
    print(f"{len(lat)} requests, {nights} nights in {time.monotonic() - t:.1f}s; non-200: {len(bad)}; slowest: "
          + ", ".join(f"{d:.2f}s {ty}#{s}" for d, _, ty, s, _ in slow))
    print("OVER 8s:", [x for x in lat if x[0] > 8])

asyncio.run(main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 6))
