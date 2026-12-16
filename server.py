"""FastAPI app shared by Modal (app.py) and local dev (local.py).

Spend guards (all adjustable with env vars):
  MAX_N              most universes per run (default 1000)
  TOTAL_BUDGET_USD   lifetime cap on Claude spend, never resets (default 5)
  PER_IP_RUNS_HOUR   real runs per visitor IP per hour (default 30; venue Wi-Fi shares one IP)
  DEMO_PASSCODE      if set, only visitors with the passcode get real Claude runs;
                     everyone else gets the fake-data demo (open to everyone when unset)
"""
import asyncio
import itertools
import os
import random
import time
from collections import defaultdict, deque
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

import core

STATIC = Path(__file__).parent / "static"
MAX_N = int(os.environ.get("MAX_N", "1000"))
MAX_POOL = 6
TOTAL_BUDGET = float(os.environ.get("TOTAL_BUDGET_USD", "5"))
PER_IP_RUNS_HOUR = int(os.environ.get("PER_IP_RUNS_HOUR", "30"))
# Conservative pre-run estimates: Haiku per universe, Sonnet per twin, plus the final report.
EST_PER_UNIVERSE = float(os.environ.get("EST_PER_UNIVERSE_USD", "0.001"))
EST_PER_TWIN = 0.03
EST_REPORT = 0.06
FAN_DESC = os.environ.get("FAN_DESC", "local asyncio pool")


class MemoryLedger:
    """Total spend ledger. Modal swaps in a modal.Dict-backed one so all containers share it."""

    def __init__(self):
        self.d = {}

    async def get(self, day):
        return self.d.get(day, 0.0)

    async def add(self, day, usd):
        self.d[day] = self.d.get(day, 0.0) + usd


def pair_stats(rs):
    ok = [r for r in rs if "error" not in r]
    if not ok:
        return {"score": 0, "click_spar": 0, "chem": 0, "spar": 0, "n": 0}
    cs = 100 * sum(core.quadrant(r) == "click_spar" for r in ok) / len(ok)
    chem = sum(r["chemistry"] for r in ok) / len(ok)
    spar = sum(r["sparring"] for r in ok) / len(ok)
    return {"score": round(0.5 * cs + 0.25 * chem + 0.25 * spar, 1), "click_spar": round(cs),
            "chem": round(chem), "spar": round(spar), "n": len(ok)}


def make_api(fanout, static_dir: Path = STATIC, ledger=None) -> FastAPI:
    """fanout(jobs, mock) -> async iterator of simulation results (any order).
    jobs is a list of (twin_a, twin_b, universe_index, seed)."""
    api = FastAPI()
    ledger = ledger or MemoryLedger()
    ip_runs = defaultdict(deque)

    def today():
        return "total"  # one lifetime bucket: the budget never resets

    def passcode():
        return os.environ.get("DEMO_PASSCODE", "").strip()

    @api.get("/")
    async def index():
        return FileResponse(static_dir / "index.html")

    @api.get("/api/config")
    async def config():
        return {
            "passcode_required": bool(passcode()) and not core.MOCK,
            "mock_only": core.MOCK,
            "max_n": MAX_N,
            "max_pool": MAX_POOL,
            "total_budget_usd": TOTAL_BUDGET,
            "spent_usd": round(await ledger.get(today()), 4),
        }

    async def guard(req, body, est):
        """Decide real Claude run vs fake-data demo. Reserves the estimate when live."""
        ip = (req.headers.get("x-forwarded-for") or (req.client.host if req.client else "?")).split(",")[0].strip()
        if core.MOCK:
            return True, "server is in fake-data mode"
        if passcode() and (body.get("passcode") or "").strip() != passcode():
            return True, "no passcode, showing fake data"
        q, now = ip_runs[ip], time.time()
        while q and now - q[0] > 3600:
            q.popleft()
        if len(q) >= PER_IP_RUNS_HOUR:
            return True, f"rate limit: {PER_IP_RUNS_HOUR} real runs per hour"
        spent = await ledger.get(today())
        if spent + est > TOTAL_BUDGET:
            return True, f"this run would pass the ${TOTAL_BUDGET:.2f} total budget (${spent:.2f} spent)"
        q.append(now)
        await ledger.add(today(), est)  # reserve; reconciled when the run ends
        return False, ""

    async def run_fan(jobs, mock, acc, label):
        """Fan jobs out, yielding (sse_trace_or_None, result). Tracks containers and cost."""
        t0, done, containers = time.time(), 0, set()
        step = max(1, len(jobs) // 8)
        yield core.sse("trace", {"step": "modal", "msg": f"Dispatching {len(jobs):,} {label} to {FAN_DESC}"}), None
        async for r in fanout(jobs, mock):
            acc["sim"] += r.pop("cost", 0.0) or 0.0
            containers.add(r.pop("container", "?"))
            done += 1
            msg = None
            if done % step == 0 or done == len(jobs):
                msg = core.sse("trace", {"step": "modal", "msg": f"{done:,}/{len(jobs):,} back · {len(containers)} "
                                         f"container{'s' if len(containers) != 1 else ''} · {time.time() - t0:.1f}s",
                                         "containers": len(containers), "done": done})
            yield msg, r

    def plan_event(steps):
        return core.sse("plan", {"steps": steps})

    def stream_response(gen):
        return StreamingResponse(gen, media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    async def finish(mock, est, acc, finished):
        if mock:
            return 0.0
        actual = acc["meter"]["usd"] + acc["sim"]
        # If the visitor left mid-run, universes still in flight aren't counted yet: keep the reservation.
        await ledger.add(today(), (actual if finished else max(actual, est)) - est)
        return actual

    async def pair_phase(a, b, n, seed, mock, acc):
        """Main 1,000-universe run for one pair of twins, then the matchmaker report."""
        yield core.sse("twins", {"a": a, "b": b})
        openers = []
        if n >= 40:
            yield core.sse("status", {"msg": "Drafting 4 openers to test"})
            yield core.sse("trace", {"step": "plan", "msg": f"{core.SMART_MODEL} drafts 4 openers; each gets a quarter of the universes"})
            try:
                openers = await core.draft_openers(a, b, mock)
            except Exception as e:
                yield core.sse("trace", {"step": "plan", "msg": f"Opener drafting failed, running without the test: {str(e)[:120]}"})
        if openers:
            yield core.sse("openers", {"openers": openers})
            variants = [dict(a, forced_opener=o["text"], opener_k=k) for k, o in enumerate(openers)]
            jobs = [(variants[i % len(variants)], b, i, seed) for i in range(n)]
        else:
            jobs = [(a, b, i, seed) for i in range(n)]
        yield core.sse("status", {"msg": f"Fanning out {n:,} conversations"})
        results = []
        async for tr, r in run_fan(jobs, mock, acc, "universes"):
            if tr:
                yield tr
            if r is None:
                continue
            results.append(r)
            yield core.sse("result", r)
        st = pair_stats(results)
        yield core.sse("trace", {"step": "judge", "msg": f"Claude judged {st['n']:,} conversations: "
                                 f"{st['click_spar']}% click & spar, mean chemistry {st['chem']}, sparring {st['spar']}"})
        yield core.sse("status", {"msg": "Reading the best moments"})
        yield core.sse("trace", {"step": "report", "msg": f"{core.SMART_MODEL} reads the top moments and writes "
                                 "the reason to meet + opener"})
        try:
            rep = await core.final_report(a, b, results, mock)
            ok = [r for r in results if "error" not in r]
            if openers and ok:
                test = []
                for k, o in enumerate(openers):
                    rs = [r for r in ok if r.get("opener_k") == k]
                    test.append({**o, "k": k, "n": len(rs), "swapped": sum(r["swapped"] for r in rs),
                                 "rate": round(100 * sum(r["swapped"] for r in rs) / len(rs)) if rs else 0})
                win = max(test, key=lambda t: (t["rate"], t["swapped"]))
                ex = sorted([r for r in ok if r.get("opener_k") == win["k"]], key=lambda r: (r["swapped"], r["chemistry"]), reverse=True)
                rep.update({"opener": win["text"], "opener_from": a["name"], "opener_test": test, "opener_winner": win["k"]})
                if ex:
                    rep["quoted_universe"] = ex[0]["i"]
                yield core.sse("trace", {"step": "report", "msg": f"Opener test: \"{win['angle']}\" wins, swapped numbers in "
                                         f"{win['rate']}% of its {win['n']} universes. The letter sends it."})
            else:
                yield core.sse("trace", {"step": "report", "msg": f"Opener inspired by universe #{rep['quoted_universe'] + 1}, opens on the argument"})
        except Exception as e:
            rep = {"error": str(e)[:300]}
        yield core.sse("report", rep)
        try:
            yield core.sse("chaos", await core.chaos_universe(a, b, seed, mock))
        except Exception:
            pass

    @api.post("/api/run")
    async def run(req: Request):
        body = await req.json()
        n = max(1, min(MAX_N, int(body.get("n", 100))))
        seed = int(body.get("seed") or random.randint(1, 10**6))
        est = 2 * EST_PER_TWIN + EST_REPORT + n * EST_PER_UNIVERSE
        mock, reason = await guard(req, body, est)

        async def stream():
            acc, finished = {"meter": core.cost_meter(), "sim": 0.0}, False
            yield core.sse("mode", {"live": not mock, "reason": reason, "n": n})
            yield plan_event([
                "Build an AI twin of each person from only what they shared",
                f"Draft 4 candidate openers with {core.SMART_MODEL} and give each a quarter of the universes",
                f"Fan out {n:,} universes on Modal: one short conversation each, simulated + judged by {core.SIM_MODEL}",
                "Stream every verdict back live: which opener gets them swapping numbers?",
                f"{core.SMART_MODEL} reads the best moments: reason to meet + an opener only they'd get",
            ])
            yield core.sse("status", {"msg": "Building AI twins", "n": n})
            try:
                pa, pb = body["a"], body["b"]
                yield core.sse("trace", {"step": "twin", "msg": f"{core.SMART_MODEL} building twins of "
                                         f"{pa.get('name') or 'A'} and {pb.get('name') or 'B'}"})
                a, b = await asyncio.gather(core.build_twin(pa, mock), core.build_twin(pb, mock))
                for t in (a, b):
                    yield core.sse("trace", {"step": "twin", "msg": f"Twin of {t['name']} built from "
                                             f"{', '.join(t.get('sources') or ['name only'])}"})
                async for ev in pair_phase(a, b, n, seed, mock, acc):
                    yield ev
                finished = True
            except Exception as e:
                yield core.sse("status", {"msg": f"Error: {str(e)[:200]}"})
            finally:
                cost = await finish(mock, est, acc, finished)
            yield core.sse("done", {"cost_usd": round(cost, 4)})

        return stream_response(stream())

    @api.post("/api/pool")
    async def pool(req: Request):
        body = await req.json()
        people = [p for p in body.get("people", []) if (p.get("name") or "").strip()][:MAX_POOL]
        n = max(1, min(MAX_N, int(body.get("n", 100))))
        k = max(2, min(40, int(body.get("k", 30))))
        seed = int(body.get("seed") or random.randint(1, 10**6))
        pairs = list(itertools.combinations(range(len(people)), 2))
        est = len(people) * EST_PER_TWIN + EST_REPORT + (len(pairs) * k + n) * EST_PER_UNIVERSE
        mock, reason = (True, "") if len(people) < 3 else await guard(req, body, est)

        async def stream():
            if len(people) < 3:
                yield core.sse("status", {"msg": "Add at least 3 people with names"})
                yield core.sse("done", {})
                return
            acc, finished = {"meter": core.cost_meter(), "sim": 0.0}, False
            yield core.sse("mode", {"live": not mock, "reason": reason, "n": n, "pool": True})
            yield plan_event([
                f"Build AI twins for all {len(people)} people",
                f"Screen all {len(pairs)} pairs cheaply: {k} universes each ({len(pairs) * k} total) on Modal",
                "Rank pairs by how often they click and spar",
                f"Send the most promising pair to the full {n:,}-universe run, testing 4 openers",
                f"{core.SMART_MODEL} writes the reason to meet + opener",
            ])
            yield core.sse("status", {"msg": f"Building {len(people)} AI twins"})
            try:
                yield core.sse("trace", {"step": "twin", "msg": f"{core.SMART_MODEL} building {len(people)} twins in parallel"})
                twins = await asyncio.gather(*[core.build_twin(p, mock) for p in people])
                yield core.sse("pool_twins", {"twins": twins, "pairs": pairs, "k": k})
                yield core.sse("status", {"msg": f"Screening {len(pairs)} pairs"})
                jobs = [(twins[x], twins[y], pi * k + j, seed) for pi, (x, y) in enumerate(pairs) for j in range(k)]
                by_pair = defaultdict(list)
                async for tr, r in run_fan(jobs, mock, acc, f"screening universes ({len(pairs)} pairs × {k})"):
                    if tr:
                        yield tr
                    if r is None:
                        continue
                    pi = r["i"] // k
                    by_pair[pi].append(r)
                    yield core.sse("pair_result", {"pair": pi, "stats": pair_stats(by_pair[pi])})
                ranking = sorted(({"pair": pi, "a": pairs[pi][0], "b": pairs[pi][1], **pair_stats(by_pair[pi])}
                                  for pi in range(len(pairs))), key=lambda x: -x["score"])
                yield core.sse("pool_rank", {"ranking": ranking})
                top = ranking[0]
                ta, tb = twins[top["a"]], twins[top["b"]]
                yield core.sse("trace", {"step": "plan", "msg": f"Top pair: {ta['name']} × {tb['name']} "
                                         f"({top['click_spar']}% click & spar in screening). Sending to the full run."})
                async for ev in pair_phase(ta, tb, n, seed + 1, mock, acc):
                    yield ev
                finished = True
            except Exception as e:
                yield core.sse("status", {"msg": f"Error: {str(e)[:200]}"})
            finally:
                cost = await finish(mock, est, acc, finished)
            yield core.sse("done", {"cost_usd": round(cost, 4)})

        return stream_response(stream())

    api.mount("/static", StaticFiles(directory=static_dir), name="static")
    return api
