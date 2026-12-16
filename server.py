"""FastAPI app shared by Modal (app.py) and local dev (local.py)."""
import asyncio
import random
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

import core

STATIC = Path(__file__).parent / "static"
MAX_N = 1000


def make_api(fanout, static_dir: Path = STATIC) -> FastAPI:
    """fanout(a, b, n, seed) -> async iterator of simulation results (any order)."""
    api = FastAPI()

    @api.get("/")
    async def index():
        return FileResponse(static_dir / "index.html")

    @api.post("/api/run")
    async def run(req: Request):
        body = await req.json()
        n = max(1, min(MAX_N, int(body.get("n", 100))))
        seed = int(body.get("seed") or random.randint(1, 10**6))

        async def stream():
            yield core.sse("status", {"msg": "Building AI twins", "n": n})
            a, b = await asyncio.gather(core.build_twin(body["a"]), core.build_twin(body["b"]))
            yield core.sse("twins", {"a": a, "b": b})
            yield core.sse("status", {"msg": f"Fanning out {n} conversations"})
            results = []
            async for r in fanout(a, b, n, seed):
                results.append(r)
                yield core.sse("result", r)
            yield core.sse("status", {"msg": "Reading the best moments"})
            try:
                rep = await core.final_report(a, b, results)
            except Exception as e:
                rep = {"error": str(e)[:300]}
            yield core.sse("report", rep)
            yield core.sse("done", {})

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    api.mount("/static", StaticFiles(directory=static_dir), name="static")
    return api
