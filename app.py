"""Modal app: `modal serve app.py` (dev) or `modal deploy app.py`.

Needs a Modal secret named "anthropic" containing ANTHROPIC_API_KEY.
"""
import os

import modal

image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install("anthropic>=0.80", "fastapi[standard]", "httpx")
    .env({"MOCK": os.environ.get("MOCK", "0"),
          "SIM_MODEL": os.environ.get("SIM_MODEL", "claude-haiku-5-5"),
          "SMART_MODEL": os.environ.get("SMART_MODEL", "claude-sonnet-5-5"),
          "TOTAL_BUDGET_USD": os.environ.get("TOTAL_BUDGET_USD", "5"),
          "MAX_N": os.environ.get("MAX_N", "1000"),
          "PER_IP_RUNS_HOUR": os.environ.get("PER_IP_RUNS_HOUR", "30"),
          "FAN_DESC": "Modal function `simulate` (up to 100 containers × 10 concurrent each)"})
    .add_local_python_source("core", "server")
    .add_local_dir("static", "/root/static")
)
app = modal.App("thousand-conversations")
# MOCK=1 deploys need no Anthropic key, so the secret is only required for real runs.
secrets = [] if os.environ.get("MOCK") == "1" else [modal.Secret.from_name("anthropic")]


@app.function(image=image, secrets=secrets, max_containers=100, timeout=300, retries=0)
@modal.concurrent(max_inputs=10)
async def simulate(a: dict, b: dict, i: int, seed: int, mock: bool) -> dict:
    """One simulated universe: a short conversation between the twins, scored by Claude."""
    import core
    r = await core.simulate_one(a, b, i, seed, mock)
    r["container"] = os.environ.get("MODAL_TASK_ID", "?")  # which Modal container ran this universe
    return r


@app.function(image=image, secrets=secrets, timeout=1800, max_containers=1)
@modal.concurrent(max_inputs=20)
@modal.asgi_app()
def web():
    from pathlib import Path

    from server import make_api

    budget = modal.Dict.from_name("thousand-conversations-budget", create_if_missing=True)

    class DictLedger:  # total spend shared by every container
        async def get(self, day):
            return float(await budget.get.aio(day, 0.0))

        async def add(self, day, usd):
            await budget.put.aio(day, float(await budget.get.aio(day, 0.0)) + usd)

    async def fanout(jobs, mock):
        # 1,000 universes in parallel across Modal containers, streamed back as each one finishes.
        async for r in simulate.starmap.aio(
            [(*j, mock) for j in jobs], order_outputs=False, return_exceptions=True
        ):
            if isinstance(r, BaseException):
                continue
            yield r

    return make_api(fanout, Path("/root/static"), ledger=DictLedger())
