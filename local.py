"""Run locally without Modal: MOCK=1 uvicorn local:api --port 8000"""
import asyncio

import core
from server import make_api

SEM = asyncio.Semaphore(50)


async def fanout(jobs, mock):
    async def one(a, b, i, seed):
        async with SEM:
            r = await core.simulate_one(a, b, i, seed, mock)
            r["container"] = "local"
            return r
    for fut in asyncio.as_completed([one(*j) for j in jobs]):
        yield await fut


api = make_api(fanout)
