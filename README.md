# 1,000 Conversations

Two people. Their AI twins meet in **1,000 parallel universes** at once on Modal. Each universe comes back as an
envelope on a wall of 1,000: sealed in plum if the twins **swapped numbers or made plans**, open if they just said
goodbye. The headline counts up live: *"In 412 of 1,000 universes, they swapped numbers."*

Claude also scores every conversation on **chemistry** and **productive disagreement** (in the collapsible
"How they got on" map):

| | low disagreement | high disagreement |
|---|---|---|
| **high chemistry** | Easy friends | **Click & spar** (the best kind) |
| **low chemistry** | Polite & boring | Just clash |

At the end, Claude reads the best moments and writes **the reason you two should meet** (quoting what each person
chose to share) and **an opener that starts on the exact argument they sparred best on** ("Settle something for
me: ..."), so it could only be sent to that person. The receiver never sees universes or AI; only the sender sees
"inspired by universe #N". One tap opens it in **WhatsApp**, ready to send.

**Opener test.** Before the fan-out, Claude drafts 4 different first messages (shared ground, the argument, a
question, playful). Each one is line 1 in a quarter of the universes, so the 1,000 runs are an experiment: the
bars race live and the letter sends the opener that got them swapping numbers most often. The verdict also shows
which settings worked best ("Where to meet").

**Who should meet?** Pool mode takes 3 to 6 people, screens every pair cheaply (30 universes each, all in parallel on
Modal), ranks the pairs and sends the most promising one to the full 1,000-universe run.

**Choose what to share.** Each person decides what their twin is built from: a few lines, a GitHub username, pasted
Spotify top artists, pasted Kindle highlights. Nothing else is read.

**Agent trace.** A live panel shows the agent's plan, what was sent to Modal, how many containers ran it, and what came back.

Built solo at the AI Agents Lab Pre-Christmas Hack at Imperial.

## Tracks and sponsors

- **Track 03 · 1soul Matchmaker.** It spots who should meet (pool mode ranks every pair), gives a specific reason
  (quoting what each person chose to share), writes an opener only they'd get, and lets each person choose what
  their twin is built from. The look follows 1soul's warm, letter-writing style (no 1soul logo is used).
- **Track 01 · Best agent on Modal.** The agent plans, fans out up to 1,000 Claude calls across up to 100 Modal
  containers (`starmap`, 10 concurrent inputs each), streams each result back, and the trace panel shows what it
  decided, what ran on Modal, how many containers, and what came back.
- **Track 02 · Book it.** After the verdict, the best-performing setting becomes a kind of place to meet. It
  shows three venues (clearly labelled simulated, nothing is booked), three times, and both people must approve
  before a calendar invite (.ics) can be downloaded.
- **Anthropic.** Claude Sonnet 5.5 builds the twins and writes the verdict; Claude Haiku 5.5 simulates and judges
  every universe with structured outputs.


## How it uses Modal

```
 browser ──POST /api/run──▶  web  (Modal ASGI app, FastAPI, 1 container)
   ▲                           │ 1. Sonnet builds 2 twins, drafts 4 openers
   │ server-sent events        │ 2. simulate.starmap.aio(1,000 jobs, order_outputs=False)
   │ (one per universe,        ▼
   │  as soon as it lands)   simulate  (Modal function, up to 100 containers × 10 concurrent)
   │                           │   each call: 1 universe = 1 Haiku call (conversation + scores)
   └───────────────────────────┘ 3. Sonnet reads the results: verdict, winning opener
                               budget ledger: modal.Dict (lifetime $ cap shared by every container)
```

- `web` is a `@modal.asgi_app()` that streams progress back while the fan-out runs.
- `simulate` is `@modal.concurrent(max_inputs=10)` with `max_containers=100`, so a 1,000-universe run spreads
  across dozens of containers; each result carries its `MODAL_TASK_ID`, and the trace panel counts distinct containers live.
- The Anthropic key lives in a Modal Secret; the spend cap lives in a `modal.Dict` so every container sees the same total.

## How it works

1. **Twins.** Each person shares a name, a few lines and optionally a GitHub username, Spotify top artists or Kindle highlights. Claude Sonnet 5.5 builds a twin:
   voice, interests, strong opinions, quirks (public GitHub bio and repos are pulled in when given).
2. **Fan-out on Modal.** `simulate.starmap.aio(..., order_outputs=False)` launches N universes (default 1,000) across
   up to 100 Modal containers with 10 concurrent inputs each. Every universe gets a different setting (stuck in a lift,
   a 3am hackathon, a delayed train...), a different opening dynamic and a different spark topic.
3. **Simulate + judge.** Each universe is one Claude Haiku 5.5 call with structured output: a 6-8 line conversation,
   then chemistry (0-100), sparring (0-100), whether they swapped numbers, the best line and a verdict.
4. **Live stream.** Results stream back over server-sent events the moment each container finishes, so the wall of
   envelopes fills in real time.
5. **Matchmaker.** Claude Sonnet 5.5 reads the quadrant split, the topics that produced the best sparring and the top
   moments, and writes the reason to meet plus the opener.

Cost: a 1,000-universe run is 1,000 short Haiku calls plus 3 Sonnet calls, about $0.90 (estimated from 100-universe runs).

## Run it

```bash
pip install -r requirements.txt
modal setup                                             # once
modal secret create anthropic ANTHROPIC_API_KEY=sk-ant-...
modal serve app.py                                      # dev URL with hot reload
# or: modal deploy app.py
```

Open the printed `web` URL. Use the slider (or `?n=50`) for cheap test runs.

Without any keys: `MOCK=1 uvicorn local:api --port 8000` runs the full UI on fake data
(`MOCK=1 modal serve app.py` does the same on Modal).

**Replay last run** replays the most recent finished run at demo speed (saved in the browser), which is a good safety net
for live demos.

Models can be swapped with `SIM_MODEL` / `SMART_MODEL` env vars at deploy time.

## Files

- `app.py`: Modal app (fan-out function + ASGI web endpoint)
- `core.py`: twins, simulation prompt, scoring, final report
- `server.py`: FastAPI routes and SSE stream
- `local.py`: local runner without Modal
- `static/index.html`: the live quadrant UI (vanilla JS + SVG)

## Spend guards

Real Claude runs are capped in the app (set the numbers as env vars when you run `modal deploy`):

| Env var | Default | What it does |
|---|---|---|
| `MAX_N` | 1000 | Most universes per run |
| `TOTAL_BUDGET_USD` | 5 | Lifetime cap on Claude spend (never resets), tracked in a shared `modal.Dict`: the estimate is reserved before a run and actual usage recorded after |
| `PER_IP_RUNS_HOUR` | 30 | Real runs per visitor per hour |
| `DEMO_PASSCODE` | unset | Put it in the `anthropic` Modal secret. Only visitors with it get real runs; everyone else gets fake data. Unset means open to everyone |

When a guard trips, the run still happens on fake data and the chart shows a **FAKE DATA** badge instead of
**LIVE · CLAUDE**. For an absolute ceiling, also set a monthly spend limit on the Anthropic Console.
