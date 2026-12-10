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
        rule = compiler.finalize(await asyncio.wait_for(fn(case["text"]), 40), case["text"])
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

asyncio.run(main(sys.argv[1].split(",")))
