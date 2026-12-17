"""Story-aware, platform-specific social metadata for Mythveil."""
import json
import re

from pipeline.state import load_job, save_job, job_dir
from pipeline.production import read_script
from pipeline.niche_config import get_job_niche

TIKTOK_VIDEO_CAPTION_UNITS = 2200
INSTAGRAM_CAPTION_CHARS = 2200
INSTAGRAM_HASHTAG_LIMIT = 5
TIKTOK_HASHTAG_LIMIT = 5


def _clean(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()


def _utf16_units(value):
    return len(str(value).encode("utf-16-le")) // 2


def _clip(value, limit, counter=len):
    """Clip predictably within the platform's actual character-counting rule."""
    value = _clean(value)
    limit = max(0, int(limit))
    if not value or limit == 0:
        return ""
    if counter(value) <= limit:
        return value

    suffix = "…"
    content_limit = max(0, limit - counter(suffix))
    output = ""
    for word in value.split():
        candidate = (output + " " + word).strip()
        if counter(candidate) > content_limit:
            break
        output = candidate
    if output:
        return output + suffix

    # A single overlong token: clip by Unicode code point while reserving
    # room for the ellipsis (and count UTF-16 units for TikTok).
    clipped = ""
    for character in value:
        if counter(clipped + character + suffix) > limit:
            break
        clipped += character
    return clipped + suffix if clipped else ""

def _youtube_search_title(title):
    """Keep the human hook searchable; avoid leading emoji and generic prefixes."""
    value = _clean(title)
    value = re.sub(r"^[^\w#]+", "", value, flags=re.UNICODE)
    value = re.sub(r"\s+", " ", value).strip()
    return _clip(value, 100, len)


def _youtube_search_terms(title, narration, niche, limit=12):
    """Extract only phrases/words already present in the approved story metadata."""
    title = _clean(title)
    narration = _clean(narration)
    niche = _clean(niche)
    stop = {
        "the", "and", "for", "with", "that", "this", "from", "into", "when", "do", "does", "we", "our", "while", "even", "during",
        "where", "what", "why", "how", "does", "did", "are", "was", "were",
        "you", "your", "they", "them", "their", "about", "after", "before",
        "have", "has", "had", "can", "could", "would", "should", "will",
        "people", "thing", "things", "really", "just", "very", "more", "most",
    }
    candidates = []
    primary = re.sub(r"[!?.,:;]+$", "", title).strip()
    if primary:
        candidates.append(primary)
    for source in (title, narration[:1600], niche):
        for word in re.findall(r"[A-Za-z][A-Za-z'-]{2,}", source):
            if word.casefold() not in stop:
                candidates.append(word.casefold())
    output = []
    seen = set()
    for item in candidates:
        term = _clean(item)
        key = term.casefold()
        if not term or key in seen or len(term) > 100:
            continue
        seen.add(key)
        output.append(term)
        if len(output) >= max(1, int(limit)):
            break
    return output


def _story_emoji(title, narration, niche):
    text = (str(title) + " " + str(narration[:900]) + " " + str(niche)).casefold()
    groups = (
        (("ocean", "sea", "underwater", "shark", "whale", "flood", "river"), "🌊"),
        (("space", "planet", "star", "galaxy", "moon", "astronaut"), "🚀"),
        (("animal", "wildlife", "tiger", "jaguar", "bird", "wolf", "forest"), "🐾"),
        (("mystery", "secret", "vanished", "unexplained", "hidden", "strange"), "🕵️"),
        (("myth", "legend", "god", "dragon", "ancient", "folklore"), "🏛️"),
        (("science", "experiment", "physics", "invention", "technology", "machine"), "🧠"),
        (("survive", "survival", "disaster", "danger", "escape"), "⚠️"),
        (("history", "civilization", "empire", "war", "kingdom"), "📜"),
        (("love", "relationship", "heart", "betrayal", "emotion"), "💔"),
        (("what if", "imagine", "suppose"), "🤯"),
        (("how", "why", "mechanism", "discover", "learn"), "🔎"),
    )
    for terms, emoji in groups:
        if any(
            re.search(r"(?<![a-z0-9])" + re.escape(term) + r"(?![a-z0-9])", text)
            for term in terms
        ):
            return emoji
    return "✨"

def _story_hashtags(title, narration, niche, rules, disclosure_required, limit):
    """Keep brand, story-specific tags and niche tags in a relevance-first order."""
    limit = max(0, int(limit))
    if limit == 0:
        return []
    excluded = set()
    if not disclosure_required:
        excluded_values = rules.get("hashtags_excluded_when_disclosure_disabled", [])
        if not isinstance(excluded_values, list):
            excluded_values = []
        excluded = {
            re.sub(r"[^a-z0-9]", "", str(term).casefold())
            for term in excluded_values if str(term).strip()
        }

    combined = (str(title) + " " + str(narration[:1200])).casefold()

    def contains(*terms):
        return any(
            re.search(r"(?<![a-z0-9])" + re.escape(term.casefold()) + r"(?![a-z0-9])", combined)
            for term in terms
        )

    stop_words = {
        "the", "and", "for", "with", "beneath", "above", "into", "from", "why", "how", "do", "does", "we", "our",
        "when", "where", "what", "this", "that", "before", "after",
        "against", "over", "under", "about", "your", "their", "there",
        "they", "them", "then", "than", "onto", "upon",
    }
    title_words = [
        word for word in re.findall(r"[A-Za-z0-9]{3,}", str(title))
        if word.casefold() not in stop_words
    ]
    title_tag = "".join(word[:1].upper() + word[1:] for word in title_words[:2])

    topic_terms = [
        "whatif" if contains("what if") else "",
        "mystery" if contains("mystery", "mysterious", "unexplained") else "",
        "wildlife" if contains("wildlife", "animal", "tiger", "jaguar", "bird", "whale", "wolf") else "",
        "ocean" if contains("ocean", "sea", "underwater", "shark", "whale", "coral", "flood", "river") else "",
        "science" if contains("science", "physics", "experiment", "scientific") else "",
        "history" if contains("history", "ancient", "civilization", "century") else "",
        "mythology" if contains("myth", "legend", "folklore", "dragon") else "",
        "space" if contains("space", "planet", "galaxy", "moon", "star") else "",
        "psychology" if contains("psychology", "brain", "memory", "behavior") else "",
        "survival" if contains("survive", "survival", "escape", "disaster") else "",
        "technology" if contains("technology", "invention", "machine", "robot") else "",
        "phones" if contains("phone", "phones", "smartphone", "mobile") else "",
        "relationships" if contains("relationship", "dating", "friendship", "family") else "",
        "money" if contains("money", "budget", "bills", "spending", "shopping") else "",
        "worklife" if contains("work", "job", "office", "school", "study") else "",
        "sleep" if contains("sleep", "tired", "dream", "bedtime") else "",
        "food" if contains("food", "cooking", "meal", "eating") else "",
        "socialmedia" if contains("social media", "notifications", "messages", "online") else "",
        "everydaylife" if contains("daily life", "everyday", "routine", "habit") else "",
    ]
    seeds = rules.get("hashtag_seed", [])
    if not isinstance(seeds, list):
        seeds = []
    brand = _clean(rules.get("brand", "Mythveil")) or "Mythveil"
    # Put the video's actual subject before brand/community labels. Generic
    # tags never displace the strongest story-specific discovery terms.
    candidates = []
    if title_tag:
        candidates.append(title_tag)
    candidates.extend(topic_terms)
    if niche:
        candidates.append(niche)
    candidates.extend(seeds)
    candidates.extend([brand, "storytelling"])

    tags = []
    seen = set()
    for item in candidates:
        tag = re.sub(r"[^A-Za-z0-9]", "", str(item))
        key = tag.casefold()
        if not tag or key in excluded or key in seen:
            continue
        seen.add(key)
        tags.append("#" + tag)
        if len(tags) >= limit:
            break
    return tags

def make_hashtags(title, niche, content_type, rules, disclosure_required=True):
    # Compatibility wrapper for existing callers.
    return _story_hashtags(title, "", niche, rules, disclosure_required, TIKTOK_HASHTAG_LIMIT)


def _disclosure(content_type, rules):
    if not rules.get("fiction_disclosure_required", False):
        return ""
    mapping = rules.get("disclosure_text", {})
    value = _clean(mapping.get(content_type, "")) if isinstance(mapping, dict) else ""
    if not value:
        raise ValueError("Niche requires disclosure but has no disclosure text for this content type.")
    return value


def _engagement_question(title, narration, content_type):
    text = (str(title) + " " + str(narration[:1200])).casefold()
    if "what if" in text or "imagine" in text:
        return "🤔 What do you think would happen next? Tell us your theory below."
    if any(term in text for term in ("mystery", "unexplained", "secret", "vanished")):
        return "🔍 What’s your explanation? Share your theory in the comments."
    if any(term in text for term in ("wildlife", "animal", "tiger", "jaguar", "bird", "whale")):
        return "🐾 What surprised you most about this story?"
    if any(term in text for term in ("how ", "why ", "science", "mechanism")):
        return "🧠 Did you know this already, or did you learn something new?"
    return "💬 Which part stayed with you? Share your thoughts below."


def _compose_caption(title, disclosure, narration, follow_text, question, hashtags, limit, counter):
    """Fit useful copy without ever cutting a mandatory fiction disclosure."""
    separator = "\n\n"
    disclosure = _clean(disclosure)
    if disclosure and counter(disclosure) > limit:
        raise ValueError("Mandatory fiction disclosure exceeds the platform caption limit.")

    title = _clean(title)
    title_budget = max(
        0, limit - counter(disclosure) - (counter(separator) if disclosure else 0)
    )
    if counter(title) > title_budget:
        title = _clip(title, title_budget, counter)

    question = _clean(question)
    follow_text = _clean(follow_text)
    hashtag_text = _clean(" ".join(hashtags))

    def join(parts):
        return separator.join(part for part in parts if part)

    # Optional engagement and follow copy yields before title/disclosure.
    fixed = [title, disclosure, question, follow_text, hashtag_text]
    while counter(join(fixed)) > limit:
        if fixed[3]:
            fixed[3] = ""
        elif fixed[2]:
            fixed[2] = ""
        elif fixed[4]:
            fixed[4] = ""
        else:
            fixed[0] = _clip(
                fixed[0],
                max(0, limit - counter(fixed[1]) - (counter(separator) if fixed[1] else 0)),
                counter,
            )
            if counter(join(fixed)) > limit:
                raise ValueError("Title and mandatory disclosure cannot fit the platform limit.")

    title, disclosure, question, follow_text, hashtag_text = fixed
    fixed_text = join(fixed)
    remaining = max(
        0, limit - counter(fixed_text) - (counter(separator) if fixed_text else 0)
    )
    story = _clip(narration, remaining, counter)
    caption = join([title, disclosure, story, question, follow_text, hashtag_text])
    if counter(caption) > limit:
        raise AssertionError("Caption builder exceeded its platform limit.")
    return caption

def build_metadata(job_id):
    job = load_job(job_id)
    if not job.get("creator_id"):
        raise PermissionError("Job creator_id is missing; metadata publishing is blocked.")
    script = read_script(job_id)
    niche_config = get_job_niche(job)
    rules = niche_config.get("metadata_rules", {})
    brand = _clean(rules.get("brand", niche_config.get("display_name", "Mythveil"))) or "Mythveil"
    content_type = job.get("content_type", "")
    niche = _clean(job.get("niche", niche_config.get("display_name", "")))
    title = _clean(script.get("title", ""))
    narration = _clean(script.get("narration", ""))
    if not title or not narration:
        raise ValueError("Social metadata requires a story title and narration.")
    disclosure = _disclosure(content_type, rules)
    emoji = _story_emoji(title, narration, niche)
    # Social captions may use a restrained visual cue; YouTube keeps its searchable
    # human-written hook clean, with no leading emoji or generic channel prefix.
    social_title = title if title.startswith(emoji) else (emoji + " " + title)
    youtube_title = _youtube_search_title(title)
    youtube_search_terms = _youtube_search_terms(title, narration, niche)
    hashtags = _story_hashtags(
        title, narration, niche, rules, bool(disclosure),
        max(TIKTOK_HASHTAG_LIMIT, INSTAGRAM_HASHTAG_LIMIT)
    )
    tiktok_tags = hashtags[:TIKTOK_HASHTAG_LIMIT]
    instagram_tags = hashtags[:INSTAGRAM_HASHTAG_LIMIT]
    question = _engagement_question(title, narration, content_type)
    platform_follow = rules.get("platform_follow_text", {})
    if not isinstance(platform_follow, dict):
        platform_follow = {}
    generic_follow = "Follow @Mythveil for more stories worth questioning. ✨"
    tiktok_follow = _clean(platform_follow.get("tiktok", "")) or generic_follow
    instagram_follow = _clean(platform_follow.get("instagram", "")) or generic_follow

    # TikTok video posting APIs count UTF-16 code units; use the stricter
    # documented API ceiling so scheduled/direct-post delivery cannot reject it.
    tiktok_title = _clip(social_title, 90, _utf16_units)
    tiktok_caption = _compose_caption(
        tiktok_title, disclosure, narration, tiktok_follow, question,
        tiktok_tags, TIKTOK_VIDEO_CAPTION_UNITS, _utf16_units
    )
    instagram_caption = _compose_caption(
        social_title, disclosure, narration, instagram_follow, question,
        instagram_tags, INSTAGRAM_CAPTION_CHARS, len
    )
    # YouTube gets its own clean, searchable title and story-specific description,
    # not a reused short-form caption. The title and opening narration naturally
    # repeat the central search phrase without keyword stuffing.
    youtube_follow = _clean(rules.get("youtube_follow_text", "")) or generic_follow
    youtube_hashtags = hashtags[:3]
    youtube_description = _compose_caption(
        youtube_title, disclosure.upper() if disclosure else "", narration,
        youtube_follow, question, youtube_hashtags, 5000, len
    )
    configured_youtube_tags = rules.get("youtube_tags", [])
    if not isinstance(configured_youtube_tags, list):
        configured_youtube_tags = []
    # YouTube video tags share a 500-character total budget.
    youtube_tags = []
    seen_youtube_tags = set()
    for item in youtube_search_terms + [niche, brand] + [tag.lstrip("#") for tag in hashtags] + configured_youtube_tags:
        tag = _clean(item)
        key = tag.casefold()
        if not tag or key in seen_youtube_tags or len(tag) > 100:
            continue
        candidate = youtube_tags + [tag]
        if sum(len(value) for value in candidate) + max(0, len(candidate) - 1) > 500:
            continue
        youtube_tags.append(tag)
        seen_youtube_tags.add(key)
        if len(youtube_tags) >= 30:
            break
    youtube = {
        "title": youtube_title,
        "description": youtube_description,
        "tags": youtube_tags,
        "hashtags": youtube_hashtags,
        "search_terms": youtube_search_terms,
        "primary_search_phrase": youtube_search_terms[0] if youtube_search_terms else youtube_title,
        "title_limit": 100,
        "description_limit": 5000,
        "tags_character_limit": 500,
        "category": rules.get("youtube_category", "Entertainment"),
    }
    package = {
        "schema_version": 3,
        "creator_id": job["creator_id"],
        "video_profile": job.get("video_profile", "youtube_shorts"),
        "target_duration_seconds": int(job.get("target_duration_seconds", 120)),
        "max_duration_seconds": int(job.get("max_duration_seconds", 180)),
        "aspect_ratio": job.get("aspect_ratio", "9:16"),
        "job_id": job_id,
        "niche_id": niche_config["niche_id"],
        "disclosure_required": bool(disclosure),
        "fiction_disclosure": bool(disclosure),
        "youtube": youtube,
        "tiktok": {
            "title": tiktok_title,
            "caption": tiktok_caption,
            "description": tiktok_caption,
            "hashtags": tiktok_tags,
            "character_limit": TIKTOK_VIDEO_CAPTION_UNITS,
            "character_count_utf16": _utf16_units(tiktok_caption),
        },
        "instagram": {
            "title": social_title,
            "caption": instagram_caption,
            "description": instagram_caption,
            "hashtags": instagram_tags,
            "character_limit": INSTAGRAM_CAPTION_CHARS,
            "character_count": len(instagram_caption),
            "hashtag_limit": INSTAGRAM_HASHTAG_LIMIT,
        },
    }
    path = job_dir(job_id) / "reports" / "platform_metadata.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise FileExistsError("Metadata already exists; refusing to overwrite it.")
    path.write_text(json.dumps(package, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    job["outputs"]["metadata"] = str(path)
    save_job(job)
    return path
