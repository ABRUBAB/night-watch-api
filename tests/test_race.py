"""Offline test of the provider race: fake providers, no network. usage: python tests/test_race.py"""
import asyncio, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import compiler

TEXT = "If the amount is 5000 or more, hold it as an account takeover and keep checking the rest."
GOOD = {"when": {"fact": "event.amount", "op": "gte", "value": 5000}, "decision": "HOLD", "reason": "ACCOUNT_TAKEOVER",
        "freeze": False, "stop": False}
started = {}


def fake(name, delay, ok=True):
    async def fn(texts):
        started[name] = time.monotonic() - T0
        await asyncio.sleep(delay)
        if not ok:
            raise RuntimeError("down")
        return [GOOD for _ in texts]
    return name, fn


async def case(tiers, expect_first, expect_started_at0):
    global T0
    started.clear(); compiler.COMPILED.clear(); compiler.TEMPLATES.clear(); compiler.COOL.clear()
    compiler._providers = lambda: tiers
    os.environ["HEDGE_S"] = "1.0"
    T0 = time.monotonic()
    out = await compiler._compile_batch([TEXT])
    at0 = sorted(n.rsplit(":", 1)[0] for n, t in started.items() if t < 0.05)  # provider family, any key
    ok = TEXT in out and at0 == sorted(x.rsplit(":", 1)[0] for x in expect_started_at0)
    print(("ok  " if ok else "FAIL"), f"started at t=0: {at0}; all starts: { {k: round(v, 2) for k, v in started.items()} }")
    return ok


async def main():
    g = [fake("g:a:0", 3.0), fake("g:a:1", 3.0)]
    n = [fake("nim:x:0", 0.5), fake("nim:x:1", 0.5)]
    r1 = await case([g, n], "nim:x:0", ["g:a:0", "nim:x:0"])                    # NIM raced from t=0 and wins fast
    g2 = [fake("g:a:0", 0.2, ok=False), fake("g:a:1", 0.3)]
    r2 = await case([g2, [fake("nim:x:0", 5.0)]], "g:a:1", ["g:a:0", "nim:x:0"])  # Gemini fails fast -> next Gemini joins
    r3 = await case([[fake("g:a:0", 0.2)]], "g:a:0", ["g:a:0"])                  # no NIM configured: unchanged behaviour
    print("\nALL PASS" if r1 and r2 and r3 else "\nFAILED")

asyncio.run(main())
