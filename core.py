"""Core logic for 1,000 Conversations: twins, simulated chats, scoring, final report.

Plain async Python so it runs both inside Modal (app.py) and locally (local.py).
Set MOCK=1 to run the whole pipeline without an Anthropic key.
"""
import asyncio
import json
import os
import random
import re

import httpx

SIM_MODEL = os.environ.get("SIM_MODEL", "claude-haiku-5-5")      # 1,000x, cheap
SMART_MODEL = os.environ.get("SMART_MODEL", "claude-sonnet-5-5")   # twins + final report
MOCK = os.environ.get("MOCK") == "1"

# $ per million tokens (input, output) for cost tracking / budget caps
PRICES = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-5": (2.0, 10.0), "claude-opus-5-5": (4.0, 20.0)}
import contextvars

_cost = contextvars.ContextVar("cost", default=None)  # per-task {"usd": float} accumulator


def cost_meter() -> dict:
    """Start metering Claude spend for the current task; returns the live accumulator."""
    m = {"usd": 0.0}
    _cost.set(m)
    return m


def _record_usage(model, usage):
    pin, pout = PRICES.get(model, (4.0, 20.0))
    m = _cost.get()
    if m is not None:
        m["usd"] += (usage.input_tokens * pin + usage.output_tokens * pout) / 1e6

_client = None


def client():
    global _client
    if _client is None:
        import anthropic
        _client = anthropic.AsyncAnthropic(max_retries=2)
    return _client


async def _json_call(model, system, user, schema, max_tokens=2000, effort="low", patience=150):
    """One structured-output call. Backs off on rate limits / overload for up to `patience` seconds,
    because 1,000 parallel universes will hit the account's rate limit on lower usage tiers."""
    import anthropic
    loop = asyncio.get_running_loop()
    start, delay = loop.time(), 2.0
    while True:
        try:
            return await _json_call_once(model, system, user, schema, max_tokens, effort)
        except (anthropic.RateLimitError, anthropic.InternalServerError, anthropic.APIConnectionError):
            if loop.time() - start > patience:
                raise
            await asyncio.sleep(delay * random.uniform(0.5, 1.5))
            delay = min(delay * 1.7, 20)


async def _json_call_once(model, system, user, schema, max_tokens, effort):
    resp = await client().messages.create(
        model=model,
        max_tokens=max_tokens,
        system=system,
        messages=[{"role": "user", "content": user}],
        output_config={
            "effort": effort,
            "format": {"type": "json_schema", "schema": schema},
        },
    )
    _record_usage(model, resp.usage)
    if resp.stop_reason == "refusal":
        raise RuntimeError("refused")
    text = next(b.text for b in resp.content if b.type == "text")
    return json.loads(text)


# ---------------------------------------------------------------- twins

async def fetch_github(username: str) -> str:
    if not username:
        return ""
    username = username.strip().lstrip("@")
    try:
        async with httpx.AsyncClient(timeout=8, headers={"User-Agent": "thousand-conversations"}) as h:
            u = (await h.get(f"https://api.github.com/users/{username}")).json()
            repos = (await h.get(f"https://api.github.com/users/{username}/repos?sort=pushed&per_page=12")).json()
        lines = [f"GitHub: {u.get('name') or username}. Bio: {u.get('bio') or '-'}. "
                 f"Location: {u.get('location') or '-'}. Followers: {u.get('followers', 0)}."]
        if isinstance(repos, list):
            for r in repos[:12]:
                if r.get("fork"):
                    continue
                lines.append(f"- repo {r['name']} ({r.get('language') or '?'}): {r.get('description') or ''}")
        return "\n".join(lines)
    except Exception:
        return ""


TWIN_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string"},
        "one_liner": {"type": "string"},
        "voice": {"type": "string"},
        "interests": {"type": "array", "items": {"type": "string"}},
        "strong_opinions": {"type": "array", "items": {"type": "string"}},
        "quirks": {"type": "array", "items": {"type": "string"}},
        "shared_items": {"type": "array", "items": {"type": "string"}},
        "archetype": {"type": "string", "enum": ["Dreamer", "Theorist", "Spark", "Caretaker", "Strategist"]},
    },
    "required": ["name", "one_liner", "voice", "interests", "strong_opinions", "quirks", "shared_items", "archetype"],
    "additionalProperties": False,
}


MOCK_INTERESTS = ["agents", "climbing", "espresso", "open source", "Rust", "jazz", "running", "film photography",
                  "chess", "sourdough", "F1", "sci-fi", "urbanism", "poker", "synths", "cycling"]
MOCK_OPINIONS = ["tabs are fine actually", "most AI demos are vapourware", "London has the best hackathons",
                 "remote work is overrated", "Python is too slow for anything serious", "TDD is a cult",
                 "Oxford commas are mandatory", "crypto was a net good", "pineapple belongs on pizza",
                 "the best code is deleted code", "startups should never raise", "vinyl sounds better"]


def _clip(text, n=2500):
    text = (text or "").strip()
    return text[:n] + ("..." if len(text) > n else "")


async def build_twin(person: dict, mock: bool = MOCK) -> dict:
    """Build an AI twin only from what the person chose to share."""
    name = (person.get("name") or "Someone").strip()
    about = _clip(person.get("about"), 1500)
    spotify = _clip(person.get("spotify"), 1200)
    kindle = _clip(person.get("kindle"), 2500)
    gh = await fetch_github(person.get("github") or "")
    sources = [s for s, v in [("about", about), ("GitHub", gh), ("Spotify", spotify), ("Kindle", kindle)] if v]
    if mock:
        await asyncio.sleep(0.6)
        h = random.Random(name)
        return {
            "name": name,
            "one_liner": about[:90] or f"{name}, builder of slightly-too-ambitious side projects",
            "voice": h.choice(["quick, dry, asks follow-up questions", "warm, rambling, loves a tangent",
                               "precise, sceptical, cites sources"]),
            "interests": h.sample(MOCK_INTERESTS, 4),
            "strong_opinions": h.sample(MOCK_OPINIONS, 3),
            "quirks": ["answers questions with questions"],
            "archetype": h.choice(["Dreamer", "Theorist", "Spark", "Caretaker", "Strategist"]),
            "shared_items": [x.strip() for x in (spotify or about or "").split(",") if x.strip()][:4] or h.sample(MOCK_INTERESTS, 2),
            "sources": sources,
        }
    shared = [f"What they wrote about themselves:\n{about}" if about else "",
              gh,
              f"Their Spotify top artists/tracks (pasted by them):\n{spotify}" if spotify else "",
              f"Their Kindle highlights (pasted by them):\n{kindle}" if kindle else ""]
    twin = await _json_call(
        SMART_MODEL,
        "You build faithful, specific 'AI twins' of real people from only what they chose to share. "
        "Stay grounded in the evidence; infer plausible opinions from their work, music and reading, but keep "
        "them specific (name tools, artists, books, places, ideas). Opinions should be ones a person might "
        "actually argue about. Refer to the person by name or as 'they': never assume a gender from a name.",
        f"Name: {name}\n\n" + "\n\n".join(x for x in shared if x) + "\n\n"
        "Return the twin: a one-line summary, how they talk (voice), 4-6 interests, "
        "4-6 strong opinions they'd defend, 1-3 conversational quirks, and shared_items: 3-6 specific items "
        "copied verbatim from what they shared (a repo name, an artist, a book highlight, a phrase they wrote), "
        "and the archetype that fits them best (Dreamer, Theorist, Spark, Caretaker or Strategist).",
        TWIN_SCHEMA, max_tokens=4000, effort="low",
    )
    twin["name"] = name
    twin["sources"] = sources
    return twin


# ---------------------------------------------------------------- simulations

SETTINGS = [
    "stuck in a broken lift at Imperial for 20 minutes",
    "sharing the last table at a busy coffee shop",
    "paired up at 3am during a hackathon",
    "sat next to each other on a delayed train to Edinburgh",
    "queueing for the same food truck",
    "both waiting out the rain under a bus shelter",
    "seated together at a friend's wedding",
    "on the same five-a-side team, post-match pint",
    "both lost at a conference venue looking for the same room",
    "neighbours on a 10-hour flight",
    "volunteering at the same Christmas market stall",
    "in the queue for a gig, an hour early",
]
MOODS = ["in a great mood", "tired after a long week", "distracted by their phone", "a bit defensive today",
         "buzzing after good news", "hungry and impatient", "shy at first", "feeling contrarian", "nervous",
         "relaxed, nowhere to be", "slightly hungover", "in a reflective mood"]
PRESSURE = ["They have about two minutes before one of them has to leave.", "They have ten minutes.",
            "They have all evening.", "One of them keeps checking the time.", "They have about half an hour."]
OPENERS = [
    "One of them has a strong reaction to something the other says early on.",
    "They start with small talk that quickly turns into a real topic.",
    "One of them asks a provocative question.",
    "They discover a shared interest, then disagree about it.",
    "One of them is having a bad day.",
    "They get stuck on a hypothetical.",
    "One of them misreads the other's joke.",
    "One of them finds the other's favourite topic a bit boring.",
    "They start on opposite sides of something they both care about.",
    "The small talk is awkward and takes a while to warm up.",
]

_SUB = {"type": "integer"}
SIM_SCHEMA = {
    "type": "object",
    "properties": {
        "lines": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"speaker": {"type": "string", "enum": ["A", "B"]}, "text": {"type": "string"}},
                "required": ["speaker", "text"],
                "additionalProperties": False,
            },
        },
        "topic": {"type": "string"},
        "riffing": _SUB, "curiosity": _SUB, "warmth": _SUB, "momentum": _SUB,
        "disagreement": _SUB, "respect": _SUB, "sharpening": _SUB,
        "swapped_numbers": {"type": "boolean"},
        "best_line_index": {"type": "integer"},
        "verdict": {"type": "string"},
    },
    "required": ["lines", "topic", "riffing", "curiosity", "warmth", "momentum", "disagreement", "respect",
                 "sharpening", "swapped_numbers", "best_line_index", "verdict"],
    "additionalProperties": False,
}

SIM_SYSTEM = (
    "You simulate a short, realistic first conversation between two people's AI twins, then judge it as a strict, "
    "sceptical observer. Write 8-10 short lines (max ~25 words each), alternating speakers A and B, in each twin's "
    "voice, honouring their mood and the time pressure. The last 1-2 lines are their goodbye: given how it went "
    "and the time pressure, they either explicitly swap numbers / make a concrete plan, or they simply part ways. Let it go wherever it naturally goes: real first "
    "conversations often fizzle, stay polite, misfire or get prickly. Do not force a happy ending. Refer to people "
    "by name or 'they'; never assume a gender.\n\n"
    "Then rate each 0-10 (integers; use the whole scale; 5 is an ordinary chat between strangers):\n"
    "- riffing: do they build on each other's ideas and jokes? (0 none, 5 some back-and-forth, 9+ rare, electric)\n"
    "- curiosity: real questions about the other person? (0 none, 5 polite questions, 9+ fascinated)\n"
    "- warmth: do they seem to like each other? (0 cold/irritated, 5 cordial, 9+ instant fondness)\n"
    "- momentum: would they want to keep talking? (0 escape ASAP, 5 indifferent, 9+ can't stop)\n"
    "- disagreement: how much they genuinely disagree (0 agree on everything, 5 one real difference, 9+ opposed)\n"
    "- respect: during disagreement, do they stay generous? (0 dismissive/hostile, 5 civil, 9+ steelman each other)\n"
    "- sharpening: does the disagreement teach either of them something? (0 nothing, 5 a little, 9+ both shift)\n"
    "swapped_numbers: by the end, did they swap numbers or make a concrete plan to meet again? Only true if it "
    "explicitly happens in the lines. best_line_index: the single line that best captures their dynamic (prefer a "
    "moment of good-natured disagreement). verdict: max 12 words."
)


def _twin_card(label, t):
    return (f"{label}: {t['name']} - {t['one_liner']}. Voice: {t['voice']}. Interests: "
            f"{', '.join(t['interests'])}. Opinions: {'; '.join(t['strong_opinions'])}. "
            f"Quirks: {', '.join(t['quirks'])}.")


def _mock_sim(a, b, i, rng):
    pr = random.Random("|".join(sorted([a["name"], b["name"]])))
    base_c, base_s = pr.randint(35, 75), pr.randint(30, 70)
    c = max(0, min(100, int(rng.gauss(base_c, 18))))
    s = max(0, min(100, int(rng.gauss(base_s, 22))))
    topic = rng.choice(a["interests"] + b["interests"])
    lines = [
        {"speaker": "A", "text": f"Okay, controversial take: {topic} is massively overrated."},
        {"speaker": "B", "text": "Overrated by who though? The people doing it or the people tweeting about it?"},
        {"speaker": "A", "text": "Fine, the tweeters. But you have to admit the hype outruns the substance."},
        {"speaker": "B", "text": "Hype is how the substance gets funded. That's not a bug."},
        {"speaker": "A", "text": "That is the most London thing anyone has said to me today."},
        {"speaker": "B", "text": "I'll take it. Buy me a coffee and I'll defend it properly."},
    ]
    return {"lines": lines, "topic": topic, "chemistry": c, "sparring": s, "swapped_numbers": c > 70 and s > 40 and rng.random() < 0.45,
            "best_line_index": 3, "verdict": "Friendly friction over hype vs substance"}


OPENER_SCHEMA = {
    "type": "object",
    "properties": {"openers": {"type": "array", "items": {
        "type": "object", "properties": {"angle": {"type": "string"}, "text": {"type": "string"}},
        "required": ["angle", "text"], "additionalProperties": False}}},
    "required": ["openers"], "additionalProperties": False,
}
OPENER_ANGLES = ["shared ground", "the argument", "a question", "playful"]


async def draft_openers(a: dict, b: dict, mock: bool = MOCK) -> list:
    """Four candidate first messages from A to B, one per angle. The fan-out tests which one works."""
    if mock:
        return [
            {"angle": "shared ground", "text": f"You're the other person here who'd rather build than pitch. What are you making right now?"},
            {"angle": "the argument", "text": "Settle something for me: does hype fund substance or replace it? I'm on one side and I suspect you're on the other."},
            {"angle": "a question", "text": "Genuine question: what's one thing everyone at this hackathon is wrong about?"},
            {"angle": "playful", "text": "I've been told we'd argue. I'm free for exactly one coffee's worth of disagreement."},
        ]
    rep = await _json_call(
        SMART_MODEL,
        "You write first messages between two real people who have never met. Refer to people by name or 'they'; "
        "never assume a gender. Never mention AI, twins, simulations or universes. Use only facts that appear in the "
        "profiles; never invent or embellish (if someone loves jazz, do not say they play it).",
        f"{_twin_card('A', a)}\n{_twin_card('B', b)}\n\nWrite exactly 4 different first messages that {a['name']} "
        f"could send {b['name']}, one per angle, in this order: {', '.join(OPENER_ANGLES)}. Each under 30 words, "
        "specific to these two people, sounding like a real person texting.",
        OPENER_SCHEMA, max_tokens=1500, effort="low",
    )
    ops = rep["openers"][:4]
    for k, o in enumerate(ops):
        o["angle"] = OPENER_ANGLES[k] if k < len(OPENER_ANGLES) else o.get("angle", "")
    return ops


async def simulate_one(a: dict, b: dict, i: int, seed: int, mock: bool = MOCK) -> dict:
    meter = cost_meter()
    rng = random.Random(seed * 100003 + i)
    setting = rng.choice(SETTINGS)
    opener = rng.choice(OPENERS)
    forced = a.get("forced_opener")
    if forced:
        opener = (f"{a['name']} speaks first, and line 1 must be exactly this message, word for word: \"{forced}\". "
                  f"The conversation then unfolds naturally from how {b['name']} takes it.")
    mood_a, mood_b, pressure = rng.choice(MOODS), rng.choice(MOODS), rng.choice(PRESSURE)
    spark = rng.choice(a["strong_opinions"] + b["strong_opinions"] + a["interests"] + b["interests"])
    if mock:
        await asyncio.sleep(rng.uniform(0.3, 2.5))
        r = _mock_sim(a, b, i, rng)
        if forced:
            r["swapped_numbers"] = rng.random() < [0.2, 0.34, 0.26, 0.14][a.get("opener_k", 0) % 4]
    else:
        try:
            r = await _json_call(
                SIM_MODEL, SIM_SYSTEM,
                f"{_twin_card('A', a)}\n{_twin_card('B', b)}\n\nUniverse #{i + 1}. Setting: they are {setting}. "
                f"{a['name']} is {mood_a}; {b['name']} is {mood_b}. {pressure} {opener} "
                f"A possible spark: \"{spark}\".",
                SIM_SCHEMA, max_tokens=3000, effort="low",
            )
        except Exception as e:  # keep the run going; report the failure
            return {"i": i, "error": str(e)[:200], "cost": meter["usd"]}
    if "riffing" in r:
        c10 = lambda k: max(0, min(10, int(r[k])))
        clamp = lambda x: max(0, min(100, round(x)))
        # One fixed scale for every pair. Raters cluster around 4-6, so stretch that band:
        # an average sub-score of 2 maps to 0, 5 to 50, 8 to 100.
        chem_avg = (c10("riffing") + c10("curiosity") + c10("warmth") + c10("momentum")) / 4
        r["chemistry"] = clamp((chem_avg - 2) / 6 * 100)
        # Productive disagreement needs real disagreement AND good faith: 5x5 -> 30, 6x6 -> 52, 7x7 -> 78.
        quality = (c10("respect") + c10("sharpening")) / 2
        r["sparring"] = clamp((c10("disagreement") * quality / 10 - 1) / 5 * 100)
    lines = r["lines"][:10]
    bi = r["best_line_index"] if 0 <= r["best_line_index"] < len(lines) else 0
    best = lines[bi] if lines else {"speaker": "A", "text": ""}
    return {
        "i": i,
        "cost": round(meter["usd"], 6),
        "setting": setting,
        "topic": r["topic"],
        "chemistry": r["chemistry"],
        "sparring": r["sparring"],
        "swapped": bool(r.get("swapped_numbers")),
        "opener_k": a.get("opener_k"),
        "moods": [mood_a, mood_b],
        "verdict": r["verdict"],
        "best": {"speaker": a["name"] if best["speaker"] == "A" else b["name"], "text": best["text"]},
        "lines": [{"speaker": a["name"] if l["speaker"] == "A" else b["name"], "text": l["text"]} for l in lines],
    }


# ---------------------------------------------------------------- final report

def quadrant(r):
    hi_c, hi_s = r["chemistry"] >= 50, r["sparring"] >= 50
    return {(True, True): "click_spar", (True, False): "easy", (False, True): "clash", (False, False): "boring"}[(hi_c, hi_s)]


REPORT_SCHEMA = {
    "type": "object",
    "properties": {
        "headline": {"type": "string"},
        "reason_to_meet": {"type": "string"},
        "what_theyll_argue_about": {"type": "string"},
        "what_not_to_talk_about": {"type": "string"},
        "opener": {"type": "string"},
        "opener_from": {"type": "string"},
        "quoted_universe": {"type": "integer"},
    },
    "required": ["headline", "reason_to_meet", "what_theyll_argue_about", "what_not_to_talk_about", "opener", "opener_from", "quoted_universe"],
    "additionalProperties": False,
}


async def final_report(a: dict, b: dict, results: list, mock: bool = MOCK) -> dict:
    ok = [r for r in results if "error" not in r]
    n = len(ok) or 1
    counts = {}
    for r in ok:
        counts[quadrant(r)] = counts.get(quadrant(r), 0) + 1
    stats = {k: round(100 * v / n) for k, v in counts.items()}
    top = sorted(ok, key=lambda r: r["chemistry"] + 1.3 * r["sparring"], reverse=True)[:8]
    topics = {}
    for r in ok:
        if quadrant(r) == "click_spar":
            topics[r["topic"]] = topics.get(r["topic"], 0) + 1
    top_topics = sorted(topics.items(), key=lambda kv: -kv[1])[:6]
    swapped = sum(1 for r in ok if r.get("swapped"))
    clash = sorted([r for r in ok if quadrant(r) in ("clash", "boring")], key=lambda r: r["chemistry"])[:6]
    extra = {"stats": stats, "n": len(ok), "top_topics": top_topics, "swapped": swapped}
    if mock or not top:
        best = top[0] if top else {"i": 0, "best": {"speaker": a["name"], "text": ""}}
        return {
            "headline": f"{a['name']} and {b['name']} clicked and sparred in {stats.get('click_spar', 0)}% of universes",
            "reason_to_meet": "You share a love of building things fast, and you disagree about whether hype helps or hurts. That argument gets better every time you have it.",
            "what_theyll_argue_about": "Whether hype funds substance or replaces it.",
            "what_not_to_talk_about": f"Skip {clash[0]['topic'] if clash else 'work'} on the first coffee: it went cold in most universes.",
            "opener": f"Settle something for me: does hype fund substance or replace it? I have a strong opinion and I suspect you have the opposite one. Coffee this week?",
            "opener_from": a["name"],
            "quoted_universe": best["i"],
            **extra,
        }
    moments = "\n".join(
        f"Universe #{r['i'] + 1} (chem {r['chemistry']}, spar {r['sparring']}, {r['setting']}, topic: {r['topic']}): "
        f"{r['best']['speaker']}: \"{r['best']['text']}\"" for r in top)
    cold = "\n".join(f"Universe #{r['i'] + 1} (chem {r['chemistry']}, topic: {r['topic']}): {r['verdict']}" for r in clash)
    items = (f"{a['name']} shared: {'; '.join(a.get('shared_items') or [])}\n"
             f"{b['name']} shared: {'; '.join(b.get('shared_items') or [])}")
    rep = await _json_call(
        SMART_MODEL,
        "You are a sharp, warm matchmaker. You read the outcomes of many simulated first conversations "
        "between two people's AI twins and explain, specifically, why these two should meet in real life. "
        "Avoid generic praise; cite concrete shared ground and the concrete thing they will disagree about. "
        "Refer to people by name or 'they'; never assume a gender.",
        f"{_twin_card('A', a)}\n{_twin_card('B', b)}\n\nAcross {len(ok)} simulated universes: "
        f"click & spar {stats.get('click_spar', 0)}%, easy friends {stats.get('easy', 0)}%, "
        f"clash {stats.get('clash', 0)}%, polite & boring {stats.get('boring', 0)}%.\n"
        f"They swapped numbers or made plans in {swapped} of {len(ok)} universes.\n"
        f"Things each person chose to share:\n{items}\n"
        f"Topics that produced the best sparring: {top_topics}\n\nBest moments:\n{moments}\n\n"
        f"Universes that went cold:\n{cold or '(none)'}\n\n"
        f"Write: a punchy headline that leads with 'swapped numbers in {swapped} of {len(ok)} universes'; "
        "reason_to_meet (2-3 sentences, specific, quoting at least one real item from what EACH person shared, in "
        "quotes); what_theyll_argue_about (one sentence); what_not_to_talk_about (one sentence, drawn from the "
        "universes that went cold, naming the topic); and an opener: the first message one of them should send the "
        "other in real life. It opens on the argument topic from the best sparring moment above (for example "
        "'Settle something for me: ...'), takes a side, invites them to take the other, and could only be sent to "
        "this person. It must NOT mention universes, simulations, twins or AI: the receiver has never seen them. "
        "Under 45 words. opener_from is the sender's name. quoted_universe is the number of the universe that inspired the opener.",
        REPORT_SCHEMA, max_tokens=4000, effort="medium",
    )
    rep["quoted_universe"] = int(rep["quoted_universe"]) - 1
    rep.update(extra)
    return rep


def sse(event: str, data) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


CHAOS_SETTINGS = [
    "both trapped inside a Christmas cracker, waiting to be pulled",
    "rival knights at a medieval jousting tournament, mid-joust",
    "reincarnated as two pigeons fighting over one chip in Trafalgar Square",
    "two reindeer on Santa's sleigh team, arguing about route optimisation",
    "the last two biscuits in a tin, about to be eaten",
    "two NPCs in a video game who just realised they are NPCs",
]
CHAOS_SCHEMA = {
    "type": "object",
    "properties": {"lines": {"type": "array", "items": {"type": "object", "properties": {
        "speaker": {"type": "string", "enum": ["A", "B"]}, "text": {"type": "string"}},
        "required": ["speaker", "text"], "additionalProperties": False}}},
    "required": ["lines"], "additionalProperties": False,
}


async def chaos_universe(a: dict, b: dict, seed: int, mock: bool = MOCK) -> dict:
    """One deliberately silly universe, just for fun. Never counted in any stats."""
    rng = random.Random(seed * 7 + 13)
    setting = rng.choice(CHAOS_SETTINGS)
    if mock:
        setting = CHAOS_SETTINGS[0]
        lines = [{"speaker": "A", "text": "Before we get pulled: I want it on record that the paper hat is mine."},
                 {"speaker": "B", "text": "You can have the hat. I'm keeping the terrible joke. It's the only thing in here with structure."},
                 {"speaker": "A", "text": "Fine. But if the joke is about a snowman, we're no longer friends."}]
    else:
        r = await _json_call(
            SIM_MODEL,
            "You write very short, genuinely funny comedy scenes. Keep each person's real personality and opinions, "
            "but play the absurd situation completely straight. Never assume a gender.",
            f"{_twin_card('A', a)}\n{_twin_card('B', b)}\n\nThey are {setting}. Write their 3 funniest lines "
            "(A, B, A), each under 25 words, ideally with a callback to one of their real opinions.",
            CHAOS_SCHEMA, max_tokens=800, effort="low",
        )
        lines = r["lines"][:3]
    return {"setting": setting,
            "lines": [{"speaker": a["name"] if l["speaker"] == "A" else b["name"], "text": l["text"]} for l in lines]}
