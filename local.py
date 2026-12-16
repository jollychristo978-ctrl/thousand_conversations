"""Run locally without Modal: MOCK=1 uvicorn local:api --port 8000"""
import asyncio

import core
from server import make_api

SEM = asyncio.Semaphore(50)


async def fanout(a, b, n, seed, mock):
    async def one(i):
        async with SEM:
            return await core.simulate_one(a, b, i, seed, mock)
    for fut in asyncio.as_completed([one(i) for i in range(n)]):
        yield await fut


api = make_api(fanout)
