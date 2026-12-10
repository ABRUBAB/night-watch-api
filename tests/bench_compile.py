"""Accuracy/latency benchmark of rule compilation per provider. usage: python tests/bench_compile.py provider[,provider]"""
import asyncio, json, os, re, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import compiler


def canon(c):
    if isinstance(c, dict) and ("all" in c or "any" in c):
        k = "all" if "all" in c else "any"
        kids = sorted((canon(x) for x in c[k]), key=lambda x: json.dumps(x, sort_keys=True, ensure_ascii=False))
        return {k: kids}
    if isinstance(c, dict) and "not" in c:
        return {"not": canon(c["not"])}
    if isinstance(c, dict) and c.get("op") == "is_missing":
        return {"fact": c["fact"], "op": "is_missing"}
    return c


async def one(name, fn, case):
    t = time.time()
    try:
        rule = compiler.finalize((await asyncio.wait_for(fn([case["text"]]), 40))[0], case["text"])
    except Exception as e:
        return time.time() - t, False, f"ERR {str(e)[:120]}"
    ok = rule is not None and canon(rule["when"]) == canon(case["want"]["when"]) and rule["then"] == case["want"]["then"] \
        and rule["stop"] == case["want"]["stop"]
    return time.time() - t, ok, json.dumps(rule, ensure_ascii=False)[:400]


async def main(names):
    cases = json.load(open(os.path.join(os.path.dirname(__file__), "compile_cases.json"), encoding="utf-8"))
    provs = dict(p for tier in compiler._providers() for p in tier)
    gap = float(os.environ.get("BENCH_GAP", "0"))
    async def seq_run(n):
        res = []
        for c in cases:
            res.append(await one(n, provs[n], c))
            await asyncio.sleep(gap)
        return res
    for n, res in zip(names, await asyncio.gather(*(seq_run(n) for n in names))):
        good = sum(ok for _, ok, _ in res)
        print(f"== {n}: {good}/{len(cases)} exact, max {max(d for d, _, _ in res):.1f}s, avg {sum(d for d, _, _ in res)/len(res):.1f}s")
        for i, (d, ok, s) in enumerate(res):
            if not ok:
                print(f"  case {i} ({d:.1f}s): {s}")

async def batch(names):
    """All cases in ONE call per provider (how the service compiles a ruleset)."""
    cases = json.load(open(os.path.join(os.path.dirname(__file__), "compile_cases.json"), encoding="utf-8"))
    provs = dict(p for tier in compiler._providers() for p in tier)
    for n in names:
        t = time.time()
        try:
            raws = await asyncio.wait_for(provs[n]([c["text"] for c in cases]), 60)
        except Exception as e:
            print(f"== {n} batch: ERR {str(e)[:150]}"); continue
        good = 0
        for i, (c, raw) in enumerate(zip(cases, raws)):
            rule = compiler.finalize(raw, c["text"])
            ok = rule is not None and canon(rule["when"]) == canon(c["want"]["when"]) and rule["then"] == c["want"]["then"] and rule["stop"] == c["want"]["stop"]
            good += ok
            if not ok:
                print(f"  case {i}: {json.dumps(rule, ensure_ascii=False)[:300]}")
        print(f"== {n} batch: {good}/{len(cases)} exact ({len(raws)} returned) in {time.time() - t:.1f}s")

if os.environ.get("BATCH"):
    asyncio.run(batch(sys.argv[1].split(",")))
else:
    asyncio.run(main(sys.argv[1].split(",")))
