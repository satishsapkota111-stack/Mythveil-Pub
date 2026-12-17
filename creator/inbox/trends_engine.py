import subprocess
import os
import concurrent.futures

import argparse
import json
import re
import sys
import sqlite3
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

ROOT = Path.home() / "Mythveil"
ENGINE_ROOT = ROOT / "engine"
if str(ENGINE_ROOT) not in sys.path:
    sys.path.insert(0, str(ENGINE_ROOT))
from production_modes import CF, AN, AG, normalize_production_mode
from idea_sources import collect_idea_signals
from storytelling_policy import SCRIPT_GENERATION_STYLE_POLICY
from idea_history import choose_search_focus, format_recent_history, is_duplicate, load_history

INBOX = ROOT / "creator" / "inbox"
DB_PATH = ROOT / "multibot" / "control.db"
HEADERS = {"User-Agent": "Mythveil/1.0"}

# Cf, An and Ag share the same Admin-assigned niche catalogue.
def load_niche_catalog():
    """Read the Admin-maintained niche catalogue; do not hardwire search terms."""
    catalog_path = ROOT / "config" / "niche_catalog.json"
    data = json.loads(catalog_path.read_text(encoding="utf-8"))
    if not isinstance(data, list) or not all(isinstance(x, str) for x in data):
        raise RuntimeError("Admin niche catalogue is invalid.")
    return set(data)


def fetch(url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=8) as response:
        return response.read()

def parse_feed(data):
    root = ET.fromstring(data)
    items = []
    for item in root.findall(".//item"):
        title = item.findtext("title", "").strip()
        link = item.findtext("link", "").strip()
        pub = item.findtext("pubDate", "").strip()
        if title and link:
            items.append({
                "title": re.sub(r"\s+", " ", title),
                "link": link,
                "published": pub,
            })
    return items

def age_hours(pub):
    if not pub:
        return 24 * 30
    try:
        date = parsedate_to_datetime(pub)
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        return max(
            0,
            (datetime.now(timezone.utc) -
             date.astimezone(timezone.utc)).total_seconds() / 3600
        )
    except Exception:
        return 24 * 30

def normalise(value):
    return re.sub(
        r"\s+", " ",
        re.sub(r"[^a-z0-9 ]", " ", str(value).lower())
    ).strip()

def load_creator_areas(creator_id):
    with sqlite3.connect(str(DB_PATH)) as db:
        row = db.execute(
            "SELECT niche, enabled, production_mode FROM creators WHERE creator_id=?",
            (creator_id,)
        ).fetchone()

    if not row:
        raise RuntimeError("Creator is not registered in the Admin database.")
    if int(row[1] or 0) != 1:
        raise RuntimeError("This creator account is disabled by Admin.")

    try:
        mode = normalize_production_mode(row[2])
    except ValueError as exc:
        raise RuntimeError("Creator production mode must be Cf, An or Ag.") from exc

    try:
        selected = json.loads(row[0] or "[]")
    except Exception:
        raise RuntimeError("Creator niche assignments are not valid JSON.")

    catalogue = load_niche_catalog()
    if not isinstance(selected, list) or not 1 <= len(selected) <= 4:
        raise RuntimeError("Creator must have 1 to 4 Admin-assigned niches.")
    if any(not isinstance(x, str) or x not in catalogue for x in selected):
        raise RuntimeError(
            "An assigned niche is not present in the current Admin niche catalogue."
        )
    if len(set(selected)) != len(selected):
        raise RuntimeError("Duplicate niche assignments were found.")

    # Search queries are derived from Admin labels at runtime. No fixed
    # per-niche keyword profile narrows what the AI is allowed to discover.
    return {name: {"query": name} for name in selected}


def discover_signals(areas, focus=None):
    """Collect regional, publisher and community signals concurrently; each source is optional."""
    found = []
    errors = []

    def regional(region):
        url = "https://trends.google.com/trending/rss?geo=" + region
        return region, parse_feed(fetch(url))

    def niche_publishers(area, config):
        domain_query = " ".join(part for part in (config["query"], focus or "") if part)
        signals, failures = collect_idea_signals(domain_query, fetch=fetch, per_group=3)
        return area, signals, failures

    def community(area, config):
        query = urllib.parse.quote(config["query"])
        url = "https://www.reddit.com/search.rss?q=" + query + "&sort=relevance&t=month"
        return area, parse_feed(fetch(url))

    # Previously each niche's publisher and community searches ran one after
    # another. Run all independent source groups together so a slow niche does
    # not hold up the other assigned niches or regional trend feeds.
    tasks = {}
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=6 + (2 * len(areas))
    ) as pool:
        for region in ("US", "GB", "CA", "AU", "IN", "KR"):
            tasks[pool.submit(regional, region)] = ("regional", region)
        for area, config in areas.items():
            tasks[pool.submit(niche_publishers, area, config)] = ("publisher", area)
            tasks[pool.submit(community, area, config)] = ("community", area)

        for future in concurrent.futures.as_completed(tasks):
            kind, key = tasks[future]
            try:
                result = future.result()
                if kind == "regional":
                    region, items = result
                    for item in items:
                        found.append({
                            "title": item["title"], "url": item["link"],
                            "area": "*", "source": "Google Trends " + region
                        })
                elif kind == "publisher":
                    area, items, failures = result
                    for item in items:
                        found.append({
                            "title": item["title"], "url": item["url"],
                            "area": area,
                            "source": "Google News / " + item.get("search_group", "publisher")
                                      + " / " + (item.get("source_domain") or item.get("source", "publisher")),
                        })
                    errors.extend(area + " domain search: " + error for error in failures)
                else:
                    area, items = result
                    for item in items:
                        if item.get("title") and item.get("link"):
                            found.append({
                                "title": item["title"], "url": item["link"],
                                "area": area, "source": "Reddit discussion"
                            })
            except Exception as exc:
                errors.append(str(key) + " " + str(kind) + ": " + type(exc).__name__)

    unique = {}
    for item in found:
        key = (item["area"], normalise(item["title"]))
        if key[1]:
            unique.setdefault(key, item)

    # Signals are optional leads. The writer remains free to choose excellent
    # evergreen ideas when live feeds are unavailable or irrelevant.
    return list(unique.values())[:48], errors

def extract_ideas(text):
    if not isinstance(text, str):
        raise ValueError("AI returned a non-text response.")

    cleaned = text.strip()
    cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"\s*```$", "", cleaned)
    decoder = json.JSONDecoder()

    for position, char in enumerate(cleaned):
        if char == "{":
            try:
                value, _ = decoder.raw_decode(cleaned[position:])
                if isinstance(value, dict) and isinstance(value.get("ideas"), list):
                    return value["ideas"]
            except json.JSONDecodeError:
                pass

    raise ValueError("AI response did not contain valid ideas JSON.")


def build_idea_prompt(areas, signals, production_mode=CF, history=None, focus=None):
    production_mode = normalize_production_mode(production_mode)
    names = list(areas)
    signal_lines = [
        f'{i}. Niche={item["area"] if item["area"] != "*" else "Any relevant assigned niche"}; '
        f'title={item["title"]}; source={item["source"]}; URL={item["url"]}'
        for i, item in enumerate(signals, 1)
    ]

    prompt = f"""
You are Mythveil's open-ended niche discovery editor.

Admin-assigned niches:
{json.dumps(names, ensure_ascii=False)}

Generate 2 to 4 excellent, distinct short-video ideas that feel current,
relatable and worth sharing. Each premise must be 45 to 75 words and belong clearly
to exactly one Admin-assigned niche. The niche is the boundary, not a reason to sound
academic or narrow.

MODERN AUDIENCE AND TREND FIT
Think like an editor for TikTok, Instagram Reels and YouTube Shorts. Prioritize
subjects people are already discussing, searching, experiencing or sending to friends:
everyday frustrations, money and work, relationships, internet and app culture,
entertainment, sport, food, travel, practical life questions, surprising real stories,
nostalgia, humor, identity and timely developments. Follow the supplied current signals
and identify the human angle behind them. When a signal is strong, make the idea feel
connected to the conversation without simply repeating a headline. When signals are
weak or irrelevant, choose a highly relatable evergreen idea instead.
Use plain, natural English that a teenager or busy adult can understand immediately.
Avoid academic phrasing, specialist jargon, abstract mechanisms, research-paper titles
and obscure facts without a familiar hook. No forced slang, fake memes or trend claims.

DAILY-LIFE AND HUMAN THOUGHTS PRIORITY
Give at least half the ideas a recognizable everyday starting point when the
assigned niches allow it: money decisions, work and school routines, relationships,
messages and social media, attention, habits, sleep, food, shopping, transport,
family expectations, friendship, loneliness, confidence, nostalgia, small fears,
awkward moments, entertainment and ordinary choices. Focus on what people notice,
wonder, feel, argue about privately or share with friends. Make the idea useful,
funny, comforting, surprising or thought-provoking without becoming preachy.
A trend is a timely doorway into a human experience, not the whole idea. If current
signals are weak, choose a strong evergreen human question and label no trend claim.

HOOK AND ENGAGEMENT
Lead with a clear curiosity gap, recognizable situation, useful payoff, surprising
comparison, emotional stake, funny contradiction or question people will debate.
The viewer should understand why they should care in the first sentence. Make the
premise concrete and visual: show who or what is involved, what happens, and why it
matters. Favor ideas that invite comments because viewers have an experience, opinion,
memory or choice to share—not because the idea is deliberately divisive.
Do not use empty clickbait, rage bait, fake urgency or exaggerated promises.
Do not default to Hindu religious imagery or to imagery from any
religion, culture, region or faith. Use those references only when the topic
explicitly calls for them; never infer them from a creator's identity or location.

Use supplied signals as optional discovery material, not a requirement.
Strong evergreen and original ideas are welcome even when no current signal
matches. Use a signal only when it genuinely supports the premise. Never
invent a trend, source, statistic, event, quotation, real person or evidence.
Do not claim a signal supports an idea unless it actually does.

Available discovery signals:
{chr(10).join(signal_lines) if signal_lines else "No current signals were retrieved. Explore strong evergreen and original ideas within the assigned niches."}

QUALITY
Give every idea a specific, memorable hook and a clear reason to care.
Prefer a concrete angle, surprising question, useful insight, vivid situation
or meaningful human stake over vague phrases. Make ideas distinct in subject,
setting and approach. Keep language accessible and the premise concise.
Design concepts that can become compelling vertical videos, but do not force
a chase, twist, fight, mystery, fictional cast or story formula.
Do not pad the list; quality matters more than quantity.

TRUTH AND ORIGINALITY
Distinguish real information from speculation and invention. For factual,
historical, scientific or current-affairs concepts, do not fabricate facts,
sources, statistics, incidents, quotations or claims about real people.
If evidence is uncertain, make that uncertainty clear. Hypothetical concepts
must be recognizably hypothetical. Invented events and characters must not
be presented as real, documented history or authentic folklore.

VISUAL CONCEPTS
Think about how the subject could be communicated visually. Bull and Serpent are optional mascots, not the default cast or a required
idea formula. Do not repeatedly propose bull, serpent, snake or naga motifs.
Use a mascot only when the premise specifically benefits from it. Do not add
Hindu/Nepali or any other religious imagery as default atmosphere; use it only
when the actual topic calls for it. New characters, objects, locations,
visual demonstrations, diagrams and documentary-style imagery are allowed
when they suit the niche and production approach.

Each idea must contain:
title: concise, distinctive and intriguing
niche: exact spelling of one assigned niche
premise: a specific angle, hook, question or situation
trend_signal_id: optional matching signal number, otherwise null

Return ONLY valid JSON:
{{"ideas":[{{"title":"...","niche":"...","premise":"...","trend_signal_id":null}}]}}
Do not include markdown fences, explanations, idea types or extra fields.
"""

    prompt += "\n\n" + SCRIPT_GENERATION_STYLE_POLICY
    if focus:
        prompt += "\n\nCURRENT DISCOVERY LENS: " + str(focus)
    recent = format_recent_history(history or [], limit=40)
    prompt += (
        "\n\nCROSS-WORKFLOW ORIGINALITY — avoid repeating or lightly repackaging "
        "recent Trends, How and What If suggestions. A new title is not enough: "
        "change the underlying subject, mechanism, setting and explanatory angle.\n"
        + (recent or "No previous suggestions are recorded for this Creator.")
    )

    return prompt


def validate_ideas(raw, areas, signals, provider, history=None):
    assigned = set(areas)
    clean = []
    titles = set()

    for idea in raw:
        if not isinstance(idea, dict):
            continue

        title = re.sub(r"\s+", " ", str(idea.get("title", "")).strip())
        niche = str(idea.get("niche", "")).strip()
        premise = re.sub(
            r"\s+", " ", str(idea.get("premise", "")).strip()
        )

        if not title or not premise or niche not in assigned:
            continue
        if not 45 <= len(premise.split()) <= 75:
            continue

        key = normalise(title)
        if not key or key in titles:
            continue
        titles.add(key)

        candidate_for_novelty = {"title": title, "premise": premise, "niche": niche}
        if is_duplicate(candidate_for_novelty, list(history or []) + clean):
            continue

        signal = None
        try:
            index = int(idea.get("trend_signal_id")) - 1
            if 0 <= index < len(signals):
                candidate = signals[index]
                if candidate["area"] in (niche, "*"):
                    signal = candidate
        except (TypeError, ValueError):
            pass

        import uuid
        clean.append({
            "title": title[:180],
            "url": "mythveil-idea://" + uuid.uuid4().hex,
            "area": niche,
            "niche": niche,
            "premise": premise[:1600],
            "source": "Mythveil AI discovery (" + provider + ")",
            "score": None,
            "trend_signal": signal["title"] if signal else "",
            "trend_signal_url": signal["url"] if signal else "",
        })

        if len(clean) == 4:
            break

    if not 2 <= len(clean) <= 4:
        raise ValueError("AI did not produce 2–4 valid niche-matched ideas.")
    return clean


def build_local_idea_prompt(areas, signals, production_mode=CF, history=None, focus=None):
    production_mode = normalize_production_mode(production_mode)
    signal_lines = [
        f'{index}. Niche={item["area"] if item["area"] != "*" else "Any relevant assigned niche"}; '
        f'title={item["title"]}; source={item["source"]}'
        for index, item in enumerate(signals, 1)
    ]
    prompt = f"""
You are Mythveil's open-ended niche discovery editor.
Admin-assigned niches (use exact spelling): {json.dumps(list(areas), ensure_ascii=False)}
Generate 2 to 4 distinct short-video ideas that ordinary people would
understand instantly and want to watch, share or discuss. Each must belong clearly
to exactly one assigned niche. Think like an editor for TikTok, Reels and Shorts:
prioritize current conversations, relatable daily life, internet/app culture,
relationships, money, work, entertainment, sport, food, travel, useful tips,
surprising real stories, humor and nostalgia. Use supplied signals when genuinely
relevant; otherwise choose strong evergreen ideas.
Use plain conversational English, familiar situations and a clear reason to care.
Avoid academic titles, technical jargon, abstract mechanisms, obscure details,
forced slang, fake trends, rage bait and misleading clickbait. Make each hook
specific, visual and likely to prompt genuine comments or shares.
Do not default to Hindu religious imagery or to imagery from any
religion, culture, region or faith. Use those references only when the topic
explicitly calls for them; never infer them from a creator's identity or location.

Each premise must be 45 to 75 words, start with a clear everyday-language
hook, explain the specific angle and show why a real viewer would care or respond.
Keep it conversational, visually clear and easy to retell to a friend.
Do not invent real facts, live trends, sources, statistics, events or claims.
Clearly distinguish facts, uncertainty, speculation and invented scenarios.
Use current signals only when genuinely relevant; otherwise create a strong
evergreen or original idea.

Signals:
{chr(10).join(signal_lines) if signal_lines else "None retrieved; use evergreen and original ideas within the assigned niches."}

Bull and Serpent are optional mascots, not the default cast or a required
idea formula. Do not repeatedly propose bull, serpent, snake or naga motifs.
Do not add Hindu/Nepali or any other religious imagery as default atmosphere.
Use cultural references only when the actual topic calls for them.
Return only JSON:
{{"ideas":[{{"title":"...","niche":"exact assigned niche","premise":"45–75 words","trend_signal_id":null}}]}}
No idea_type or other classification fields.
"""
    prompt += "\n\n" + SCRIPT_GENERATION_STYLE_POLICY
    if focus:
        prompt += "\nCURRENT DISCOVERY LENS: " + str(focus)
    recent = format_recent_history(history or [], limit=40)
    prompt += (
        "\nCROSS-WORKFLOW ORIGINALITY: avoid repeating or lightly repackaging "
        "recent Trends, How and What If ideas. Change the underlying subject, "
        "mechanism and angle, not only the title.\n"
        + (recent or "No previous suggestions are recorded for this Creator.")
    )
    return prompt.strip()


def run_local_trends(prompt, intelligence):
    """Legacy compatibility guard: local Qwen is reserved for Guardian only."""
    raise RuntimeError(
        "Local Qwen is reserved exclusively for Guardian diagnostics and recovery; "
        "it cannot generate Trends ideas."
    )


def generate_ideas(areas, signals, state_dir=None, production_mode=CF, creator_id=None):
    """Use the primary and secondary cloud writers; Qwen is reserved for Guardian."""
    return generate_ideas_with_fallback(
        areas, signals, state_dir=state_dir, production_mode=production_mode,
        creator_id=creator_id
    )


def generate_ideas_with_fallback(areas, signals, state_dir=None, production_mode=CF, creator_id=None):
    """Use bounded cloud failover, then rotate only after a validated result."""
    history = load_history(creator_id, state_dir) if creator_id else []
    focus = choose_search_focus(history, "trends")
    prompt = build_idea_prompt(areas, signals, production_mode, history, focus)
    rotation_path = Path(state_dir or INBOX) / "provider_rotation.json"
    try:
        rotation = json.loads(rotation_path.read_text(encoding="utf-8"))
        primary = rotation.get("next", "groq")
    except Exception:
        primary = "groq"
    if primary not in ("groq", "gemini"):
        primary = "groq"

    engine_root = str(Path(__file__).resolve().parents[2] / "engine")
    if engine_root not in sys.path:
        sys.path.insert(0, engine_root)
    import intelligence as standalone_intelligence
    provider_fn = (
        standalone_intelligence._groq if primary == "groq"
        else standalone_intelligence._gemini
    )

    secondary = "gemini" if primary == "groq" else "groq"
    secondary_fn = (
        standalone_intelligence._groq if secondary == "groq"
        else standalone_intelligence._gemini
    )
    def validate_candidate(data):
        if not isinstance(data, dict) or not isinstance(data.get("ideas"), list):
            raise ValueError("Trend writer response must contain an ideas array.")
        clean = validate_ideas(
            data["ideas"], areas, signals, "AI writer", history
        )
        return {"ideas": clean}

    # Shared runner is cloud-only; no local model fallback is configured.
    result, provider_meta = standalone_intelligence._run_cloud_candidates(
        "Trend idea generation",
        provider_fn,
        prompt,
        validate_candidate,
        "ideas",
        secondary_function=secondary_fn,
        max_completion_tokens=3000,
        cloud_timeout=45,
        cloud_queue_timeout=15,
        cloud_budget_seconds=120,
        retry_rate_limits=False,
    )

    successful_provider = provider_meta["provider"]
    errors = list(provider_meta.get("cloud_errors", []))
    # Rotate the first-choice cloud writer only after a complete validated result.
    next_provider = secondary if successful_provider.casefold() == primary.casefold() else primary
    try:
        rotation_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = rotation_path.with_suffix(rotation_path.suffix + ".tmp")
        temp_path.write_text(
            json.dumps({"next": next_provider}, indent=2) + "\n",
            encoding="utf-8"
        )
        os.replace(temp_path, rotation_path)
    except Exception as exc:
        errors.append(
            "Provider rotation could not be saved: " + type(exc).__name__
        )
    return result["ideas"], successful_provider, errors


def discover(creator_id, output_path, state_dir=None):
    areas = load_creator_areas(creator_id)
    with sqlite3.connect(str(DB_PATH)) as db:
        mode_row = db.execute(
            "SELECT production_mode FROM creators WHERE creator_id=?",
            (creator_id,)
        ).fetchone()
    production_mode = normalize_production_mode(mode_row[0] if mode_row else None)
    history = load_history(creator_id, state_dir) if creator_id else []
    focus = choose_search_focus(history, "trends")
    signals, feed_errors = discover_signals(areas, focus)
    ideas, provider, provider_errors = generate_ideas_with_fallback(
        areas, signals, state_dir, production_mode, creator_id=creator_id
    )

    result = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "creator_id": creator_id,
        "available_niches": list(areas),
        "production_mode": production_mode,
        "topics": ideas,
        "provider": provider,
        "signals_found": len(signals),
        "errors": feed_errors + provider_errors,
    }

    destination = Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp = destination.with_suffix(destination.suffix + ".tmp")
    temp.write_text(
        json.dumps(result, indent=2, ensure_ascii=False),
        encoding="utf-8"
    )
    temp.replace(destination)
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--creator-id", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--state-dir", default=str(INBOX))
    args = parser.parse_args()

    result = discover(args.creator_id, args.output, args.state_dir)
    print("Creator:", args.creator_id)
    print("Available niches:", ", ".join(result["available_niches"]))
    print("Relevant candidates found:", len(result["topics"]))
    print("Saved:", args.output)
    for i, item in enumerate(result["topics"], 1):
        print(
            f"{i}. [{item['area']}] {item['title']} — "
            f"{item['source']} (score {item['score']})"
        )
    if result["errors"]:
        print("Feed issues:", "; ".join(result["errors"]))
