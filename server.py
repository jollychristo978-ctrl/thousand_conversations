"""FastAPI app shared by Modal (app.py) and local dev (local.py).

Spend guards (all adjustable with env vars):
  MAX_N              most universes per run (default 1000)
  DAILY_BUDGET_USD   hard daily cap on estimated + actual Claude spend (default 5)
  PER_IP_RUNS_HOUR   real runs per visitor IP per hour (default 6)
  DEMO_PASSCODE      if set, only visitors with the passcode get real Claude runs;
                     everyone else gets the fake-data demo
"""
import asyncio
import datetime as dt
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
DAILY_BUDGET = float(os.environ.get("DAILY_BUDGET_USD", "5"))
PER_IP_RUNS_HOUR = int(os.environ.get("PER_IP_RUNS_HOUR", "6"))
# Conservative pre-run estimate: Haiku per universe + Opus twins and report.
EST_PER_UNIVERSE = float(os.environ.get("EST_PER_UNIVERSE_USD", "0.001"))
EST_FIXED = float(os.environ.get("EST_FIXED_USD", "0.20"))


class MemoryLedger:
    """Daily spend ledger. Modal swaps in a modal.Dict-backed one so all containers share it."""

    def __init__(self):
        self.d = {}

    async def get(self, day):
        return self.d.get(day, 0.0)

    async def add(self, day, usd):
        self.d[day] = self.d.get(day, 0.0) + usd


def make_api(fanout, static_dir: Path = STATIC, ledger=None) -> FastAPI:
    """fanout(a, b, n, seed, mock) -> async iterator of simulation results (any order)."""
    api = FastAPI()
    ledger = ledger or MemoryLedger()
    ip_runs = defaultdict(deque)

    def today():
        return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")

    def passcode():
        return os.environ.get("DEMO_PASSCODE", "").strip()

    @api.get("/")
    async def index():
        return FileResponse(static_dir / "index.html")

    @api.get("/api/config")
    async def config():
        return {
            "passcode_required": bool(passcode()),
            "mock_only": core.MOCK,
            "max_n": MAX_N,
            "daily_budget_usd": DAILY_BUDGET,
            "spent_today_usd": round(await ledger.get(today()), 4),
        }

    @api.post("/api/run")
    async def run(req: Request):
        body = await req.json()
        n = max(1, min(MAX_N, int(body.get("n", 100))))
        seed = int(body.get("seed") or random.randint(1, 10**6))
        ip = (req.headers.get("x-forwarded-for") or (req.client.host if req.client else "?")).split(",")[0].strip()

        # ---- decide: real Claude run, or fake-data demo
        mock, reason = core.MOCK, "server is in fake-data mode" if core.MOCK else ""
        if not mock and passcode() and (body.get("passcode") or "").strip() != passcode():
            mock, reason = True, "no passcode, showing fake data"
        if not mock:
            q, now = ip_runs[ip], time.time()
            while q and now - q[0] > 3600:
                q.popleft()
            if len(q) >= PER_IP_RUNS_HOUR:
                mock, reason = True, f"rate limit: {PER_IP_RUNS_HOUR} real runs per hour"
        if not mock:
            spent = await ledger.get(today())
            est = EST_FIXED + n * EST_PER_UNIVERSE
            if spent + est > DAILY_BUDGET:
                mock, reason = True, f"this run would pass today's ${DAILY_BUDGET:.2f} budget (${spent:.2f} spent)"
        if not mock:
            ip_runs[ip].append(time.time())
            # Reserve the estimate up front so parallel runs can't overshoot; reconciled at the end.
            await ledger.add(today(), est)

        async def stream():
            meter = core.cost_meter()  # twins + report spend in this task
            sim_cost, finished = 0.0, False
            yield core.sse("mode", {"live": not mock, "reason": reason, "n": n})
            yield core.sse("status", {"msg": "Building AI twins", "n": n})
            try:
                a, b = await asyncio.gather(core.build_twin(body["a"], mock), core.build_twin(body["b"], mock))
                yield core.sse("twins", {"a": a, "b": b})
                yield core.sse("status", {"msg": f"Fanning out {n} conversations"})
                results = []
                async for r in fanout(a, b, n, seed, mock):
                    sim_cost += r.pop("cost", 0.0) or 0.0
                    results.append(r)
                    yield core.sse("result", r)
                yield core.sse("status", {"msg": "Reading the best moments"})
                try:
                    rep = await core.final_report(a, b, results, mock)
                except Exception as e:
                    rep = {"error": str(e)[:300]}
                finished = True
                yield core.sse("report", rep)
            except Exception as e:
                yield core.sse("status", {"msg": f"Error: {str(e)[:200]}"})
            finally:
                if not mock:
                    actual = meter["usd"] + sim_cost
                    # Swap the reservation for actual spend. If the visitor left mid-run, universes still in
                    # flight aren't counted yet, so keep at least the full reservation.
                    if not finished:
                        actual = max(actual, est)
                    await ledger.add(today(), actual - est)
            yield core.sse("done", {"cost_usd": round(meter["usd"] + sim_cost, 4) if not mock else 0})

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    api.mount("/static", StaticFiles(directory=static_dir), name="static")
    return api
