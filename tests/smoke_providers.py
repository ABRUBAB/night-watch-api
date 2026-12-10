"""Call every configured provider (model x key) once with a 2-rule batch; report exactness and latency.
usage: python tests/smoke_providers.py"""
import asyncio, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import compiler

CASES = json.load(open(os.path.join(os.path.dirname(__file__), "compile_cases.json"), encoding="utf-8"))[:2]


async def one(name, fn):
    t = time.time()
    try:
        raws = await asyncio.wait_for(fn([c["text"] for c in CASES]), 40)
        good = sum(1 for c, r in zip(CASES, raws) if (x := compiler.finalize(r, c["text"])) and x["when"] == c["want"]["when"]
                   and x["then"] == c["want"]["then"] and x["stop"] == c["want"]["stop"])
        return f"{name:55s} {good}/{len(CASES)} exact  {time.time() - t:5.1f}s"
    except Exception as e:
        return f"{name:55s} FAIL {type(e).__name__} {str(e)[:70]}  {time.time() - t:5.1f}s"


async def main():
    ps = [p for tier in compiler._providers() for p in tier]
    for line in await asyncio.gather(*(one(n, f) for n, f in ps)):
        print(line)

asyncio.run(main())
