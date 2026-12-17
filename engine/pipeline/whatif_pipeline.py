"""Independent What If counterfactual explainer workflow with a configurable video renderer adapter."""
from __future__ import annotations
import concurrent.futures
import hashlib, json, math, os, re, shutil, subprocess, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from contextvars import ContextVar
from pathlib import Path
from idea_sources import collect_idea_signals, format_idea_signals
from storytelling_policy import SCRIPT_GENERATION_STYLE_POLICY
from script_history import recent_script_context
from idea_history import (
    choose_search_focus, format_recent_history, is_duplicate,
    load_history, record_ideas,
)
from pipeline.niche_config import (
    youtube_shorts_job_fields, resolve_target_duration, narration_word_range,
    MAX_SHORTS_DURATION_SECONDS, SHORTS_MIN_AUDIO_SECONDS, validate_story_audio_duration,
)

ENGINE=Path(__file__).resolve().parents[1]
JOBS=ENGINE/"whatif_jobs"
FPS=24
WORD_MIN,WORD_MAX=165,235
_AI_PROVIDER = ContextVar("mythveil_whatif_ai_provider", default=None)

def new_job_id():
    return "mv_"+datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

def folder(job_id):
    if not re.fullmatch(r"mv_\d{8}_\d{6}_\d{6}",str(job_id)): raise ValueError("Invalid What If job ID.")
    path=JOBS/job_id
    if path.is_symlink(): raise PermissionError("Unsafe What If job path.")
    return path

def write_json(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.is_symlink(): raise PermissionError("Refusing to replace symlink.")
    tmp=path.with_name(path.name+".tmp")
    tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    os.replace(tmp,path)

def create_job(job_id,creator_id,question,chat_id,generator_mode=None):
    question=re.sub(r"\s+"," ",str(question or "")).strip()
    if not question or len(question)>500: raise ValueError("Question must be 1-500 characters.")
    if question.casefold().startswith("if "): question=question[3:].lstrip()
    if not question.casefold().startswith("what if "): question="What if "+question.lstrip("? ").strip()
    from pipeline.workflow_routing import special_workflow_generator, SPECIAL_WORKFLOW_CONFIG_VERSION
    from pipeline.special_renderer_registry import special_video_provider_snapshot
    generator_mode = special_workflow_generator("whatif", generator_mode)
    provider_snapshot = special_video_provider_snapshot(generator_mode)
    path=folder(job_id); path.mkdir(parents=True,exist_ok=False)
    for name in ("research","script","audio","render","final"): (path/name).mkdir()
    now=datetime.now(timezone.utc).isoformat()
    job={**youtube_shorts_job_fields(), "schema_version":1,"pipeline":"whatif_documentary","job_id":job_id,"creator_id":str(creator_id),
         "telegram_chat_id":int(chat_id),"question":question,"special_generator_snapshot":generator_mode,
         "special_generator_config_version":SPECIAL_WORKFLOW_CONFIG_VERSION,
         "special_generator_locked_at":now,"video_provider_snapshot":provider_snapshot,"created_at":now,"updated_at":now,
         "overall_status":"researching",
         "stages":{k:{"status":"waiting","updated_at":now,"detail":""} for k in
                   ("research","script","audio","render","video_review","private_upload","public_release")},
         "approvals":{"script":False,"finished_video":False,"private_upload":False,"public_release":False},
         "outputs":{}}
    write_json(path/"job.json",job); return job

def load_job(job_id):
    path=folder(job_id)/"job.json"
    if path.is_symlink() or not path.is_file(): raise FileNotFoundError("What If job manifest missing.")
    job=json.loads(path.read_text(encoding="utf-8"))
    if job.get("schema_version")!=1 or job.get("pipeline")!="whatif_documentary" or job.get("job_id")!=job_id:
        raise ValueError("What If job identity/schema mismatch.")
    if not job.get("special_generator_snapshot"):
        # Legacy special jobs stored the Creator's Admin mode here. That was
        # the old coupling bug, not a valid special-workflow snapshot. Migrate
        # once to this workflow's code-owned generator and preserve the old
        # value only as audit metadata.
        from pipeline.workflow_routing import special_workflow_generator, SPECIAL_WORKFLOW_CONFIG_VERSION
        from pipeline.special_renderer_registry import special_video_provider_snapshot
        job["legacy_creator_mode_snapshot"] = job.get("production_mode_snapshot")
        job["special_generator_snapshot"] = special_workflow_generator("whatif")
        job["special_generator_config_version"] = SPECIAL_WORKFLOW_CONFIG_VERSION
        job["special_generator_locked_at"] = datetime.now(timezone.utc).isoformat()
        job["video_provider_snapshot"] = special_video_provider_snapshot(job["special_generator_snapshot"])
        job.pop("production_mode_snapshot", None)
        save_job(job)
    return job

def save_job(job):
    if job.get("pipeline")!="whatif_documentary": raise ValueError("Not a What If job.")
    job["updated_at"]=datetime.now(timezone.utc).isoformat()
    write_json(folder(job["job_id"])/"job.json",job)

def owns_job(job_id,creator_id):
    try: return load_job(job_id).get("creator_id")==str(creator_id)
    except Exception: return False

def stage(job_id,name,status,detail="",_explicit_retry=False):
    job=load_job(job_id)
    if name not in job["stages"] or status not in {"waiting","running","complete","failed","awaiting_approval"}:
        raise ValueError("Invalid What If stage.")
    previous=job["stages"][name]
    if previous.get("status")=="failed" and status=="running" and not _explicit_retry:
        raise PermissionError("Failed What If stages require an explicit owner-authorized retry.")
    job["stages"][name]={"status":status,"updated_at":datetime.now(timezone.utc).isoformat(),"detail":str(detail)[:800]}
    save_job(job); return job

def parse_json(raw):
    lines=str(raw or "").strip().splitlines(); fence=chr(96)*3
    if lines and lines[0].strip().startswith(fence): lines=lines[1:]
    if lines and lines[-1].strip()==fence: lines=lines[:-1]
    text="\n".join(lines); decoder=json.JSONDecoder()
    for i,ch in enumerate(text):
        if ch=="{":
            try:
                value,_=decoder.raw_decode(text[i:])
                if isinstance(value,dict): return value
            except json.JSONDecodeError: pass
    raise ValueError("AI provider did not return complete JSON.")

def ai(prompt,budget=4096,validator=None,task_name="What If workflow AI stage",local_prompt=None,local_max_new_tokens=None,local_timeout=None,local_queue_timeout=None,cloud_budget_seconds=900,cloud_queue_timeout=30):
    # Content generation is cloud-only: OmniRoute, Gemini and Groq candidates;
    # legacy local_* parameters remain accepted for call compatibility but are ignored.
    from intelligence import _groq, _gemini, _run_cloud_candidates
    def validate_object(data):
        if not isinstance(data,dict):
            raise ValueError("What If AI response must be a JSON object.")
        return validator(data) if validator is not None else data
    result,_provider=_run_cloud_candidates(
        task_name,_gemini,prompt,validate_object,"json",
        secondary_function=_groq,max_completion_tokens=budget,
        cloud_timeout=60 if budget >= 8192 else 30,
        cloud_queue_timeout=cloud_queue_timeout,cloud_budget_seconds=cloud_budget_seconds
    )
    _AI_PROVIDER.set(_provider)
    return result


def _validate_ideas(data, history=None):
    raw=data.get("ideas")
    if not isinstance(raw,list):
        raise ValueError("What If idea discovery did not return an ideas list.")
    out=[]; seen=set(); rejected={"not_object":0,"title_format":0,"title_length":0,"angle_length":0,"sentence_count":0,"duplicate_title":0}
    for item in raw:
        if not isinstance(item,dict):
            rejected["not_object"]+=1; continue
        title=re.sub(r"\s+"," ",str(item.get("title","")).strip())
        angle=re.sub(r"\s+"," ",str(item.get("angle","")).strip())
        if not title.casefold().startswith("what if ") or not title.endswith("?"):
            rejected["title_format"]+=1; continue
        if not 15<=len(title)<=180:
            rejected["title_length"]+=1; continue
        if not 45<=len(angle)<=500:
            rejected["angle_length"]+=1; continue
        if len(re.findall(r"[.!?](?:\s|$)",angle))!=2:
            rejected["sentence_count"]+=1; continue
        candidate = {"title": title[:180], "angle": angle[:500]}
        if title.casefold() in seen or is_duplicate(candidate, list(history or []) + out):
            rejected["duplicate_title"] += 1
            continue
        seen.add(title.casefold())
        out.append(candidate)
    if len(out)<3:
        reasons=", ".join(key+"="+str(value) for key,value in rejected.items() if value)
        raise ValueError("Fewer than three distinct What If ideas with exactly two-sentence scenario angles returned (accepted="+str(len(out))+"/3; rejected: "+(reasons or "none")+"; candidates="+str(len(raw))+").")
    return out[:3]


def generate_ideas(creator_id=None, state_dir=None):
    history = load_history(creator_id, state_dir) if creator_id else []
    focus = choose_search_focus(history, "whatif")
    prompt="""You are Mythveil's What If editor for broad everyday audiences.
Create exactly THREE distinct, simple counterfactual ideas that people can picture
immediately and debate with friends.
Begin with ordinary life: phones, messages, social media, work, school, money,
shopping, transport, food, dating, friendships, family, sleep, privacy, public
manners, entertainment, sport, or a familiar rule people rarely question.
A current conversation can inspire an idea only when a real supplied signal fits.
Do not force a trend or claim a scenario is happening.

Every idea changes ONE familiar rule or condition. Explore the human consequences:
what becomes easier, awkward, funny, unfair, emotional, unexpectedly useful or
harder than expected? Keep the premise small enough to grasp in one sentence.
Prefer surprising everyday ripple effects over disasters, apocalypse, giant
engineering changes or abstract thought experiments. Avoid repeating the same
"everyone loses X" formula.

Each title must start with "What if " and end with "?".
Write exactly TWO clear, conversational sentences:
1) explain the single change and the most interesting immediate effect;
2) reveal a human reaction, unexpected complication or choice people would debate.
Use plain English, vivid examples and a clear imaginative payoff. Keep the scenario
explicitly hypothetical. Never present invented outcomes as facts or probabilities.
Avoid rage bait, stereotypes, fearmongering and misleading clickbait.

Return JSON only:
{"ideas":[{"title":"What if ...?","angle":"Two simple sentences showing the change, human consequence and debate."}]}"""
    prompt += "\n\nCURRENT SCENARIO LENS: " + focus
    recent = format_recent_history(history, limit=35)
    prompt += (
        "\n\nCROSS-WORKFLOW ORIGINALITY — avoid repeating or lightly repackaging any "
        "recent Trends, How or What If idea below. Do not merely change the year, place, "
        "character or wording; choose a new underlying subject and causal mechanism.\n"
        + (recent or "No previous suggestions are recorded for this Creator.")
    )
    signals, search_errors = collect_idea_signals(
        focus + " discoveries, fragile dependencies and consequential changes",
        fetch=_fetch, per_group=3
    )
    source_lines = format_idea_signals(signals, limit=15)
    prompt += "\n\nDOMAIN-SEARCHED DISCOVERY LEADS (inspiration only; verify facts later):\n"
    prompt += "\n".join(source_lines) if source_lines else "No publisher leads were available; use strong evergreen ideas."
    if search_errors:
        prompt += "\nSome domain groups were unavailable: " + ", ".join(search_errors)
    prompt += "\nUse these leads to widen subject coverage, not to force an idea to match a headline. Do not invent facts, citations or live events."
    ideas = ai(
        prompt, 2200,
        validator=lambda data: _validate_ideas(data, history),
        task_name="What If idea discovery",
        cloud_budget_seconds=120, cloud_queue_timeout=15
    )
    if creator_id:
        try:
            record_ideas(creator_id, ideas, "whatif", state_dir, status="shown")
        except Exception as history_error:
            print("What If idea history update failed:", type(history_error).__name__, str(history_error)[:180], flush=True)
    return ideas

def _fetch(url):
    req=urllib.request.Request(url,headers={"User-Agent":"Mythveil-WhatIfDocumentary/1.0","Accept":"application/json, application/rss+xml"})
    with urllib.request.urlopen(req,timeout=10) as response: return response.read(1500000)

def gather_sources(question):
    """Collect evidence leads concurrently; use fallbacks only for missing source types."""
    found = []
    errors = []
    q = urllib.parse.quote(question)

    def wikipedia():
        data = json.loads(_fetch(
            "https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch="
            + q + "&format=json&srlimit=4"
        ).decode())
        titles = [
            str(item.get("title", "")).strip()
            for item in data.get("query", {}).get("search", [])[:4]
            if str(item.get("title", "")).strip()
        ]

        def extract(title):
            params = urllib.parse.urlencode({
                "action": "query", "prop": "extracts", "explaintext": 1,
                "exintro": 1, "titles": title, "format": "json"
            })
            page = json.loads(_fetch(
                "https://en.wikipedia.org/w/api.php?" + params
            ).decode())
            excerpt = next(iter(
                page.get("query", {}).get("pages", {}).values()
            ), {}).get("extract", "")
            return {
                "kind": "encyclopedia_reference",
                "title": title,
                "url": "https://en.wikipedia.org/wiki/" + urllib.parse.quote(title.replace(" ", "_")),
                "publisher": "Wikipedia",
                "snippet": re.sub(r"\\s+", " ", str(excerpt))[:1400],
            }

        if not titles:
            return []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(titles))) as pool:
            return [item for item in pool.map(extract, titles) if item]

    def google_news():
        root = ET.fromstring(_fetch(
            "https://news.google.com/rss/search?q=" + q + "&hl=en&gl=US&ceid=US:en"
        ))
        items = []
        for item in root.findall(".//item")[:5]:
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            snippet = re.sub(r"<[^>]+>", " ", item.findtext("description") or "")
            if title and link:
                items.append({
                    "kind": "news_discovery", "title": title[:220], "url": link,
                    "publisher": "Google News index",
                    "snippet": re.sub(r"\\s+", " ", snippet)[:700],
                })
        return items

    def crossref():
        data = json.loads(_fetch(
            "https://api.crossref.org/works?query.bibliographic=" + q + "&rows=4"
        ).decode())
        items = []
        for item in data.get("message", {}).get("items", [])[:4]:
            titles = item.get("title") or []
            if titles:
                doi = str(item.get("DOI", ""))
                abstract = re.sub(r"<[^>]+>", " ", str(item.get("abstract", "")))
                items.append({
                    "kind": "scholarly_metadata", "title": str(titles[0])[:220],
                    "url": "https://doi.org/" + doi if doi else str(item.get("URL", "")),
                    "publisher": str(item.get("publisher", ""))[:100],
                    "snippet": re.sub(r"\\s+", " ", abstract)[:900],
                })
        return items

    # These three independent indexes run together instead of serially.
    primary = (("Wikipedia", wikipedia), ("Google News", google_news), ("Crossref", crossref))
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(fetcher): name for name, fetcher in primary}
        for future in concurrent.futures.as_completed(futures):
            try:
                found.extend(future.result())
            except Exception as exc:
                errors.append(futures[future] + ": " + type(exc).__name__)

    # Only missing categories trigger fallback calls; missing fallbacks run together.
    missing = []
    if not any(item.get("kind") == "news_discovery" for item in found):
        def gdelt():
            params = urllib.parse.urlencode({
                "query": question, "mode": "ArtList", "format": "json",
                "maxrecords": 5, "sort": "HybridRel"
            })
            data = json.loads(_fetch(
                "https://api.gdeltproject.org/api/v2/doc/doc?" + params
            ).decode())
            return [{
                "kind": "news_discovery", "title": str(item.get("title", ""))[:220],
                "url": str(item.get("url", "")),
                "publisher": str(item.get("domain", "GDELT"))[:100],
                "snippet": "", "discovered_by": "GDELT",
            } for item in data.get("articles", [])[:5]
                if str(item.get("title", "")).strip() and str(item.get("url", "")).strip()]
        missing.append(("GDELT", gdelt))

    if not any(item.get("kind") == "scholarly_metadata" for item in found):
        def openalex():
            params = urllib.parse.urlencode({"search": question, "per-page": 4})
            data = json.loads(_fetch(
                "https://api.openalex.org/works?" + params
            ).decode())
            items = []
            for item in data.get("results", [])[:4]:
                title = str(item.get("title", "")).strip()
                link = str(item.get("doi") or item.get("id") or "").strip()
                if title and link:
                    location = item.get("primary_location") or {}
                    publisher = (location.get("source") or {}).get("display_name") or "OpenAlex"
                    items.append({
                        "kind": "scholarly_metadata", "title": title[:220],
                        "url": link, "publisher": str(publisher)[:100],
                        "snippet": "", "discovered_by": "OpenAlex",
                    })
            return items
        missing.append(("OpenAlex", openalex))

    if missing:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(missing)) as pool:
            futures = {pool.submit(fetcher): name for name, fetcher in missing}
            for future in concurrent.futures.as_completed(futures):
                try:
                    found.extend(future.result())
                except Exception as exc:
                    errors.append(futures[future] + ": " + type(exc).__name__)

    # Optional broad domain sweep; retain partial primary-provider results.
    try:
        domain_signals, domain_errors = collect_idea_signals(question, fetch=_fetch, per_group=2)
        for item in domain_signals:
            found.append({"kind":"discovery_lead","title":item.get("title",""),
                "url":item.get("url",""),"publisher":item.get("source",""),
                "snippet":"","search_group":item.get("search_group","")})
        errors.extend("Domain search: "+str(x) for x in domain_errors)
    except Exception as exc:
        errors.append("Domain search: "+type(exc).__name__)

    unique = []
    seen = set()
    for item in found:
        if item.get("url") and item["url"] not in seen:
            seen.add(item["url"])
            item["id"] = "S" + str(len(unique) + 1)
            unique.append(item)
    # References enrich a counterfactual but are not a hard dependency.
    return unique[:18]



def _validate_research_data(data,question,sources):
    valid={x["id"] for x in sources}
    for key in ("known_facts","interpretations","hypotheses"):
        items=data.get(key)
        if not isinstance(items,list): raise ValueError("Malformed research list: "+key)
        if key=="known_facts" and len(items)>12: raise ValueError("Too many baseline facts.")
        if key=="interpretations" and len(items)>12: raise ValueError("Too many interpretations.")
        for claim in items:
            if not isinstance(claim,dict) or not str(claim.get("claim","")).strip():
                raise ValueError("Research contains an empty or malformed claim.")
            ids=claim.get("source_ids",[])
            if not isinstance(ids,list) or any(x not in valid for x in ids):
                raise ValueError("Unknown research source ID.")
            if key in ("known_facts","interpretations") and not ids and sources:
                raise ValueError("Baseline facts and interpretations require source IDs when references are available.")
    for key in ("uncertainties","counterpoints","surprising_angles","mechanism"):
        values=data.get(key); minimum=2 if key=="mechanism" else 1
        if not isinstance(values,list) or len([x for x in values if str(x).strip()])<minimum:
            raise ValueError("What If research is missing useful "+key+".")
    for key in ("short_answer","central_explanation"):
        if not isinstance(data.get(key),str) or len(data[key].strip())<40:
            raise ValueError("What If research needs a substantive "+key+".")
    branches=data.get("scenario_branches")
    if not isinstance(branches,list) or len(branches)<2:
        raise ValueError("What If research needs at least two distinct scenario branches.")
    branch_names=set()
    for branch_item in branches:
        if (not isinstance(branch_item,dict) or not str(branch_item.get("scenario","")).strip()
                or not isinstance(branch_item.get("causal_chain"),list)
                or len([x for x in branch_item["causal_chain"] if str(x).strip()])<2
                or not isinstance(branch_item.get("assumptions"),list)
                or not any(str(x).strip() for x in branch_item["assumptions"])
                or not str(branch_item.get("likelihood","")).strip()):
            raise ValueError("What If scenario branch is incomplete.")
        branch_key=re.sub(r"\W+"," ",str(branch_item["scenario"]).casefold()).strip()
        if branch_key in branch_names:
            raise ValueError("What If research must contain distinct scenario branches.")
        branch_names.add(branch_key)
    data.update({"schema_version":1,"question":question,"sources":sources,
                 "researched_at":datetime.now(timezone.utc).isoformat()})
    return data


def research_question(question):
    sources=gather_sources(question)
    prompt=f"""Build a useful baseline and possibility map for this What If scenario.
CREATOR PREMISE: {question}
Interpret a short premise as one clear What If scenario. Identify a recognizable baseline,
isolate exactly one changed condition, and preserve the Creator's intended subject and
scope. If a broad historical premise lacks a region or timeframe, state a defensible
scope instead of pretending the outcome applies everywhere.
REFERENCES (discovery material, not automatic proof):
{json.dumps(sources,ensure_ascii=False)}
First define the baseline and isolate the single changed condition. Trace plausible
consequences through clear causal steps and compare at least two interesting branches.
This is a creative What If explainer, not a strict documentary. References are useful
anchors and inspiration, not a requirement to prove every possibility. Clearly separate
established baseline details, interpretations, hypotheses and imaginative speculation.
If evidence is thin or unavailable, continue with transparent reasoning and label uncertain
outcomes as possibilities. Never invent citations, quotations, statistics, experiments
or real events. Use source IDs for factual claims when available; never attach fake
citations to speculative claims.
Return useful known_facts and interpretations where sources support them (zero is acceptable
when none are available), one or more plausible hypotheses, uncertainty and counterpoint,
surprising angles and causal mechanism steps.
Return at least 2 distinct scenario branches, each with assumptions, a multi-step causal chain and
a qualitative likelihood; use "not reliably quantifiable" rather than fabricated probabilities.
Return JSON:
{{"short_answer":"Conditional direct answer","central_explanation":"Baseline and changed condition with causal reasoning",
"known_facts":[{{"claim":"...","source_ids":["S1"],"confidence":"high"}}],
"interpretations":[{{"claim":"...","source_ids":["S2"],"confidence":"medium"}}],
"hypotheses":[{{"claim":"...","basis":"...","source_ids":[]}}],
"uncertainties":["..."],"counterpoints":["..."],"surprising_angles":["..."],
"mechanism":["first causal step","second causal step"],
"probability_assessment":"Qualitative only unless defensible",
"what_would_change_the_answer":"...",
"scenario_branches":[{{"scenario":"...","causal_chain":["...","..."],"likelihood":"...","assumptions":["..."]}}]}}"""
    return ai(prompt,5600,validator=lambda data:_validate_research_data(data,question,sources),task_name="What If scenario research")
def validate_script(data,research,job=None):
    title=str(data.get("title","")).strip()
    narration=re.sub(r"\s+"," ",str(data.get("narration","")).strip())
    scenes=data.get("scenes")
    if not title:
        raise ValueError("What If script needs a clear title.")
    thesis=str(data.get("thesis","")).strip()
    if len(thesis)<25:
        thesis=str(research.get("central_explanation") or research.get("short_answer") or "").strip()
    if len(thesis)<25:
        raise ValueError("What If research has no recoverable conditional thesis.")
    closing_thought=str(data.get("closing_thought","")).strip()
    if len(closing_thought)<20:
        final_sentences=re.findall(r"[^.!?]+[.!?]+|[^.!?]+$",narration)
        closing_thought=final_sentences[-1].strip() if final_sentences else ""
    if len(closing_thought)<20:
        raise ValueError("What If narration has no recoverable conditional conclusion.")
    if not narration or not isinstance(scenes, list) or len(scenes) < 1:
        raise ValueError("What If script needs narration and at least one scene.")
    words=len(narration.split())
    if job is not None and (job.get("video_profile") or job.get("target_duration_seconds")):
        target=resolve_target_duration(job)
        minimum,maximum=narration_word_range(target,job)
    else:
        minimum,maximum=WORD_MIN,WORD_MAX  # preserve pre-contract job narration budget
    if not minimum<=words<=maximum: raise ValueError(f"What If narration must be {minimum}-{maximum} words for the saved job duration; got {words}.")
    from intelligence import _repair_explainer_scenes
    clean = _repair_explainer_scenes(narration, scenes, "What If", "speculative and curious")
    ids={x["id"] for x in research["sources"]}
    kinds={"established_fact","evidence_based_interpretation","hypothesis","speculation"}
    claims=data.get("claims")
    if not isinstance(claims,list):
        claims=[]
    clean_claims=[]
    for claim in claims[:8]:
        if not isinstance(claim,dict) or len(str(claim.get("claim","")).strip())<15:
            continue
        classification=claim.get("classification")
        if classification not in kinds:
            classification="speculation"
        refs=claim.get("source_ids",[])
        if not isinstance(refs,list):
            raise ValueError("What If claim source IDs must be a list.")
        if any(ref not in ids for ref in refs):
            raise ValueError("What If script contains an unknown source ID.")
        refs=list(dict.fromkeys(refs))
        if classification in {"established_fact","evidence_based_interpretation"} and not refs:
            classification="hypothesis"
        clean_claims.append({
            "claim":str(claim["claim"]).strip()[:700],
            "classification":classification,
            "source_ids":refs,
        })
    if not clean_claims:
        for key, classification in (
            ("known_facts","established_fact"),
            ("interpretations","evidence_based_interpretation"),
            ("hypotheses","hypothesis"),
        ):
            for item in research.get(key,[]):
                if not isinstance(item,dict) or len(str(item.get("claim","")).strip())<15:
                    continue
                refs=[ref for ref in item.get("source_ids",[]) if ref in ids]
                kind=classification if refs or classification=="hypothesis" else "hypothesis"
                clean_claims.append({
                    "claim":str(item["claim"]).strip()[:700],
                    "classification":kind,"source_ids":refs,
                })
                if len(clean_claims)>=7: break
            if len(clean_claims)>=7: break
    # At least one counterfactual claim is sourced from the approved premise,
    # not fabricated evidence; classify it explicitly as speculation.
    if not any(x["classification"] in {"hypothesis","speculation"} for x in clean_claims):
        premise=str(research.get("question","")).strip()
        if premise:
            clean_claims.append({
                "claim":"The scenario's outcomes remain conditional on the changed premise: "+premise[:500],
                "classification":"speculation","source_ids":[],
            })
    claims=clean_claims[:8]
    guide_description = str(data.get("guide_description", "")).strip()
    if not 25 <= len(guide_description) <= 500:
        guide_description = ("Original fictional explainer with a distinct, topic-appropriate "
                             "silhouette and neutral clothing; no mascot or religious costume.")
    return {"schema_version":1,"title":title[:120],"question":research["question"],
        "thesis":thesis[:700],"narration":narration,"word_count":words,
        "claims":claims,"scenes":clean,"closing_thought":closing_thought[:400],
        "guide_description":guide_description[:500]}

def _compact_local_research(value):
    """Bound local research context while preserving claim and source identifiers."""
    if isinstance(value, str):
        return value[:700]
    if isinstance(value, list):
        return [_compact_local_research(item) for item in value[:5]]
    if isinstance(value, dict):
        out = {}
        for key, item in list(value.items())[:16]:
            if str(key).casefold() in {"snippet", "abstract", "extract", "content", "full_text", "body"}:
                continue
            out[str(key)] = _compact_local_research(item)
        return out
    return value

def _build_local_script_prompt(prompt, research, target_duration=90, job=None):
    full = json.dumps(research, ensure_ascii=False)
    compact = json.dumps(_compact_local_research(research), ensure_ascii=False)
    local = prompt.replace(full, compact, 1)
    minimum,maximum=narration_word_range(target_duration, job)
    instruction = f"\n\nLOCAL FALLBACK: target {target_duration} seconds; write {minimum}-{maximum} spoken words, a story-appropriate number of scenes, and exact consecutive narration coverage. Preserve the What If baseline, single changed condition, distinct causal branches, and conditional conclusion; include 3-8 correctly classified claims. Keep descriptions concise; never omit required fields. Final vertical MP4 must not exceed 180 seconds."
    return local + instruction

def write_script(research, creator_id=None, job_id=None):
    job=load_job(job_id) if job_id else None
    legacy_job=bool(job) and not job.get("video_profile") and not job.get("target_duration_seconds")
    target_duration=resolve_target_duration(job or {}) if job else 90
    minimum,maximum=(WORD_MIN,WORD_MAX) if legacy_job or job is None else narration_word_range(target_duration, job)
    prompt=f"""Write a compelling What If explainer/story for an interested general audience.
This is creative entertainment, not a strict documentary. Plausible speculation,
imaginative branches and counterfactual storytelling are welcome; keep the baseline
clear and label uncertain outcomes as possibilities.
CREATOR PREMISE: {research["question"]}
RESEARCH MAP:
{json.dumps(research,ensure_ascii=False)}
This saved job targets {target_duration} seconds in vertical 9:16. Write {minimum}-{maximum}
spoken words in clear, natural English. Count narration before returning JSON.
Fill the target naturally; never pad the story or exceed the 180-second Shorts ceiling.
Build a flexible sequence of connected narrative beats: establish the recognizable baseline, introduce the single changed condition, trace immediate and downstream consequences, explain the causal mechanisms, explore adaptation or feedback, compare a contrasting plausible branch when useful, and finish with a conditional conclusion that answers the What If question and names the key uncertainty. Combine or separate these story functions naturally; do not force one beat per scene or a fixed scene count. Distribute the saved {minimum}-{maximum}-word narration naturally across the story. The viewer must understand what changed before hearing consequences. Use concrete examples and explain mechanisms simply. Clearly separate established baseline details from assumptions and imagination.
Do not stack extra changes or invent certainty/probabilities/quotes/data/experiments/
witnesses. Avoid generic apocalypse language. Avoid repeating the premise in every scene. The closing_thought must be a complete, specific conditional conclusion (for example, what would probably change, what might not, and why); never leave it blank or use a vague slogan.
Visual storytelling: use recurring visual motifs only where they help compare the
baseline and altered world. Give every scene a distinct composition and concrete physical
action. Let the actual changed subject, environment, machine, animal, object or process
carry the scene. A presenter is optional and must appear only when a host genuinely helps;
never force a guide into every scene or use a fixed mascot. When a presenter is useful,
design an original fictional host for this video and describe it in guide_description.
Use cinematic AI-generated moving video: show the changed condition, cause, interaction,
reaction and consequence through visible movement. Vary wide, medium and close shots
with motivated camera movement. Use up to four meaningful props per scene. No tiny text,
fake charts or photorealism. Return a story-appropriate number of scenes with distinct beats, exact consecutive
narration segments, a specific environment, mood, visible story_action, background_props
(0-4), 2-4-word visual_label, and visual_direction containing visual_language, subjects
(0-4, each with id, kind, description, animate and story_role), camera (shot, move and
optional 2-8 keyframes), and optional motion_timeline.environment actions. Use
guide_action only when a presenter is actually needed; otherwise omit it.
Return 3-8 claims classified established_fact, evidence_based_interpretation,
hypothesis or speculation. Cite supplied source IDs only when a source genuinely supports
a factual baseline claim. If no supporting source is available, label the statement as
a hypothesis or speculation rather than inventing a citation. Keep counterfactual
inferences conditional. Include a substantive conditional thesis and a closing thought that states what is plausible and what remains unknown.
JSON only:
{{"title":"...","thesis":"...","narration":"...","closing_thought":"...",
"guide_description":"Original fictional explainer design tailored to this scenario...",
"claims":[{{"claim":"...","classification":"established_fact","source_ids":["S1"]}}],
"scenes":[{{"beat":"Baseline","narration_segment":"exact consecutive words","environment":"a specific baseline setting",
"mood":"...","story_action":"A visible physical demonstration of the changed condition",
"background_props":["..."],"visual_label":"Changed condition",
"visual_direction":{{"visual_language":"cinematic counterfactual comparison","subjects":[{{"id":"coastal_city","kind":"environment","description":"A coastal city before the changed condition","animate":true,"story_role":"baseline environment","action":"the tide reaches the harbor wall","screen_position":{{"x":0.5,"y":0.55}},"depth":"midground","continuity_key":"harbor_city","motion":[{{"start":0.2,"end":0.9,"action":"waterline rises along the quay","interaction":"waves strike the harbor wall","target_subject_id":"harbor_wall"}}]}}],"camera":{{"shot":"wide","move":"pull_out","angle":"high_three_quarter","framing":"harbor and coastline visible","focus_subject_id":"coastal_city"}},"composition":{{"shot_size":"wide","angle":"high_three_quarter","framing":"show the full harbor and coastline","focus_subject_id":"coastal_city","foreground":["harbor wall"],"midground":["city harbor"],"background":["coastal hills"]}},"lighting":{{"key":"late afternoon sun","fill":"cool sea bounce","rim":"soft horizon separation","atmosphere":"salt haze"}},"motion_timeline":{{"environment":[{{"start":0,"end":1,"action":"wind moves flags and harbor water"}}],"subjects":[{{"subject_id":"coastal_city","events":[{{"start":0.2,"end":0.9,"action":"waterline rises","interaction":"waves strike the harbor wall","target_subject_id":"harbor_wall"}}]}}]}},"transition_out":{{"type":"match_cut","match_subject_id":"harbor_wall","duration_seconds":0.25}}}}}}]}}"""
    prompt += "\n\n" + SCRIPT_GENERATION_STYLE_POLICY
    script_history = recent_script_context(creator_id, exclude_job_id=job_id)
    if script_history:
        prompt += "\n\n" + script_history
    return ai(prompt,8192,validator=lambda data:validate_script(data,research,job),
        task_name="What If creative counterfactual script")
def prepare_job(job_id,question,_explicit_retry=False):
    """Prepare or safely resume this exact job without repeating completed research."""
    initial_job = load_job(job_id)
    if initial_job["question"] != question:
        raise PermissionError("Question differs from reserved job.")
    base = folder(job_id)
    research_path = base / "research" / "research.json"
    script_path = base / "script" / "script.json"
    research_provider = (initial_job.get("outputs") or {}).get("research_provider")
    script_provider = (initial_job.get("outputs") or {}).get("script_provider")
    try:
        research = None
        if research_path.is_file() and not research_path.is_symlink():
            try:
                candidate = json.loads(research_path.read_text(encoding="utf-8"))
                if (isinstance(candidate, dict)
                        and candidate.get("question") == question
                        and isinstance(candidate.get("sources"), list)):
                    # A matching question is not enough: validate the complete
                    # workflow-specific research contract before reusing cached data.
                    research = _validate_research_data(
                        candidate, question, candidate["sources"]
                    )
            except (OSError, ValueError, TypeError, KeyError):
                research = None

        if research is None:
            stage(job_id, "research", "running",
                  "Research is incomplete or unavailable; retrying research for the original job.",
                  _explicit_retry=_explicit_retry)
            _AI_PROVIDER.set(None)
            research = research_question(question)
            research_provider = _AI_PROVIDER.get()
            write_json(research_path, research)
        stage(job_id, "research", "complete",
              f'{len(research.get("sources", []))} references retained for this job.')

        # A crash after writing a valid script but before updating the manifest
        # must not trigger a second AI generation or overwrite the approved text.
        script = None
        if script_path.is_file() and not script_path.is_symlink():
            try:
                candidate = json.loads(script_path.read_text(encoding="utf-8"))
                script = validate_script(candidate, research, load_job(job_id))
            except (OSError, ValueError, TypeError, KeyError):
                script = None
            if script is not None:
                # Persist the canonical validated form after recovery. Optional
                # fields (for example claims) may be reconstructed by validation;
                # review and rendering must read the same complete artifact.
                write_json(script_path, script)

        if script is None:
            stage(job_id, "script", "running",
                  "Writing or repairing the complete script; saved research is reused.",
                  _explicit_retry=_explicit_retry)
            _AI_PROVIDER.set(None)
            script = write_script(research, creator_id=initial_job.get("creator_id"),
                                  job_id=job_id)
            script_provider = _AI_PROVIDER.get()
            # write_json uses an atomic replace; an invalid/partial model response
            # never replaces a previously saved valid script.
            write_json(script_path, script)

        job = load_job(job_id)
        job["outputs"].update({
            "research": str(research_path), "script": str(script_path),
            "source_count": len(research.get("sources", [])),
            "narration_word_count": script["word_count"],
            "research_provider": research_provider or job["outputs"].get("research_provider"),
            "script_provider": script_provider or job["outputs"].get("script_provider"),
            "script_review_delivery_status": "pending",
        })
        job["overall_status"] = "awaiting_script_approval"
        job["retryable_error"] = None
        job["recovery_state"] = "script_ready_for_creator_review"
        job["failure"] = None
        save_job(job)
        stage(job_id, "script", "awaiting_approval",
              "Complete What If explainer script awaits Creator approval.")
        return load_job(job_id)
    except Exception as exc:
        current = load_job(job_id)
        failed = ("research" if current["stages"]["research"]["status"] == "running"
                  else "script")
        stage(job_id, failed, "failed", type(exc).__name__ + ": " + str(exc)[:700])
        current = load_job(job_id)
        current["overall_status"] = "retryable"
        current["retryable_error"] = type(exc).__name__ + ": " + str(exc)[:700]
        current["recovery_state"] = ("research_retryable" if failed == "research"
                                     else "script_generation_retryable")
        current["recovery_note"] = (
            "Retry this same job. Reuse completed research and preserve any valid script; "
            "do not create a replacement job or bypass Creator script approval."
        )
        save_job(current)
        raise


def retry_job(job_id, creator_id):
    """Owner-scoped retry entrypoint for recoverable research/script failures."""
    job = load_job(job_id)
    if job.get("creator_id") != str(creator_id):
        raise PermissionError("What If retry ownership mismatch.")
    if job.get("approvals", {}).get("script"):
        raise PermissionError("An approved script cannot be silently regenerated.")
    if job.get("stages", {}).get("script", {}).get("status") == "complete":
        raise PermissionError("The script is already approved; resume production instead.")
    return prepare_job(job_id, job["question"], _explicit_retry=True)
def approve_script(job_id,creator_id):
    job=load_job(job_id)
    if job["creator_id"]!=str(creator_id) or job["stages"]["script"]["status"]!="awaiting_approval": raise PermissionError("What If script ownership/approval invalid.")
    job["approvals"]["script"]=True; job["overall_status"]="script_approved"; save_job(job)
    stage(job_id,"script","complete","Creator approved the What If explainer script.")
    return load_job(job_id)

def _duration(path):
    probe=shutil.which("ffprobe")
    if not probe: raise FileNotFoundError("ffprobe unavailable.")
    p=subprocess.run([probe,"-v","error","-show_entries","format=duration","-of","default=noprint_wrappers=1:nokey=1",str(path)],capture_output=True,text=True,timeout=45,check=True)
    value=float(p.stdout.strip())
    if not math.isfinite(value) or value<=0: raise ValueError("Invalid audio duration.")
    return value

def _narration(job_id,text):
    from pipeline.production import synthesize_narration_with_timeline
    base=folder(job_id)/"audio"
    wav=base/"narration.wav"
    timeline=base/"audio_timeline.json"
    if wav.is_file() and timeline.is_file() and not wav.is_symlink() and not timeline.is_symlink():
        try:
            timeline_data=json.loads(timeline.read_text(encoding="utf-8"))
            duration=_duration(wav)
            if isinstance(timeline_data,dict) and wav.stat().st_size>=4096 and duration>0:
                return wav
        except Exception:
            pass
    # Preserve partial/corrupt artifacts for diagnosis; never overwrite them in place.
    quarantine=folder(job_id)/"recovery"/"partial_audio"
    for artifact in (wav,timeline):
        if artifact.exists() or artifact.is_symlink():
            if artifact.is_symlink():
                raise PermissionError("Unsafe narration recovery artifact.")
            quarantine.mkdir(parents=True,exist_ok=True)
            target=quarantine/(artifact.name+"."+str(int(__import__("time").time()*1000))+".incomplete")
            os.replace(artifact,target)
    return synthesize_narration_with_timeline(
        text, None, wav, timeline, queue_timeout=900, timeout=1200
    )
def _mix(job_id,narration,duration,script):
    from pipeline.audio_library import ASSETS,ROOT as AUDIO_ROOT,ensure_cinematic_drone
    ffmpeg=os.environ.get("MYTHVEIL_FFMPEG","ffmpeg"); music=ensure_cinematic_drone(); output=folder(job_id)/"audio"/"mix.wav"
    cues=("whoosh","chime","pulse","reveal","deep_hit","rising_sweep","wonder_drone","bell")
    effects=[]; cursor=0.0; total=max(1,script["word_count"])
    for i,scene in enumerate(script["scenes"]):
        span=duration*len(scene["narration_segment"].split())/total; asset=AUDIO_ROOT/ASSETS.get(cues[i%len(cues)],"")
        if asset.is_file(): effects.append((asset,int((cursor+min(1.0,span*.2))*1000)))
        cursor+=span
    cmd=[ffmpeg,"-y","-hide_banner","-loglevel","error","-i",str(narration),"-stream_loop","-1","-i",str(music)]
    filters=["[0:a]volume=1.0[n]","[1:a]atrim=duration="+f"{duration:.3f}"+",volume=0.035[m]"]; labels=["[n]","[m]"]
    for i,(asset,delay) in enumerate(effects):
        cmd+=["-i",str(asset)]; label="s"+str(i); filters.append(f"[{i+2}:a]adelay={delay}|{delay},volume=0.12,atrim=duration={duration:.3f}[{label}]"); labels.append("["+label+"]")
    filters.append("".join(labels)+f"amix=inputs={len(labels)}:duration=first:dropout_transition=2,alimiter=limit=0.95[out]")
    cmd+=["-filter_complex",";".join(filters),"-map","[out]","-t",f"{duration:.3f}","-c:a","pcm_s16le",str(output)]
    subprocess.run(cmd,check=True,timeout=600,capture_output=True)
    if not output.is_file() or output.stat().st_size<4096: raise RuntimeError("What If audio mix failed.")
    return output

def _guide_track(scene,index):
    action=(str(scene.get("story_action",""))+" "+str(scene.get("guide_action",""))).casefold()
    if any(word in action for word in ("run","chase","escape","rush","sprint")):
        action_pose="run"
    elif any(word in action for word in ("point","indicate","show","explain","gesture")):
        action_pose="point"
    elif any(word in action for word in ("reach","touch","open","pick","hold","move","examine","inspect","demonstrate")):
        action_pose="reach"
    elif any(word in action for word in ("sit","rest","wait")):
        action_pose="sit"
    elif any(word in action for word in ("startle","recoil","surprise","discover","reveal")):
        action_pose="recoil"
    else:
        action_pose="speak"
    view_sequences=[
        [0,-45,-90,-45], [45,90,180,135], [-45,0,45,90],
        [180,90,45,0], [0,45,90,180], [-90,-45,0,45],
    ]
    angles=view_sequences[index % len(view_sequences)]
    left_to_right=(index % 2)==0
    xs=[0.22,0.39,0.61,0.78] if left_to_right else [0.78,0.61,0.39,0.22]
    guide=str(scene.get("guide_action","")).strip()
    return [
        {"t":0.0,"x":xs[0],"y":0.78,"pose":"walk",
         "action":"walks into the scene and approaches the subject","facing_angle":angles[0]},
        {"t":0.30,"x":xs[1],"y":0.75,"pose":"walk",
         "action":"turns the whole body toward the subject","facing_angle":angles[1]},
        {"t":0.68,"x":xs[2],"y":0.75,"pose":action_pose,
         "action":guide or "demonstrates the scenario with a clear gesture","facing_angle":angles[2]},
        {"t":1.0,"x":xs[3],"y":0.78,"pose":"point",
         "action":"turns toward the viewer and indicates the consequence","facing_angle":angles[3]},
    ]


def _plan(script,duration):
    """Compile a workflow-independent scene plan; a presenter is optional, never forced."""
    FPS=24
    scenes=script["scenes"]
    counts=[max(1,len(s["narration_segment"].split())) for s in scenes]
    total=sum(counts)
    spans=[duration*x/total for x in counts]
    spans[-1]=duration-sum(spans[:-1])
    guide_id="whatif_guide"
    scene_prefix="whatif"
    guide_description=str(script.get("guide_description") or
        "Original fictional explainer with a topic-appropriate silhouette; no recurring mascot.")[:500]
    registry=[]
    built=[]
    for i,(scene,seconds) in enumerate(zip(scenes,spans)):
        direction=scene.get("visual_direction",{})
        if not isinstance(direction,dict):
            direction={}
        camera=direction.get("camera",{})
        if not isinstance(camera,dict):
            camera={"shot":str(camera)}
        tracks=[]
        # Old approved scripts with an explicit guide_action remain supported.
        if str(scene.get("guide_action","")).strip():
            if not registry:
                registry.append({"character_id":guide_id,"design":guide_description})
            tracks.append({"character_id":guide_id,"keyframes":_guide_track(scene,i)})
        built.append({
            "scene_id":f"{scene_prefix}_{i+1:02d}",
            "duration_seconds":seconds,
            "frame_count":max(48,round(seconds*FPS)),
            "environment":scene["environment"],
            "visual_style":"illustrated_documentary",
            "mood":scene["mood"],
            "story_action":scene["story_action"],
            "background_props":scene["background_props"],
            "visual_direction":{
                "subjects":direction.get("subjects",[]),
                "camera":camera,
                "composition":direction.get("composition",{}),
                "lighting":direction.get("lighting",{}),
                "transition_out":direction.get("transition_out",{"type":"cut"}),
                "camera_move":camera.get("move","push_in"),
                "motion_timeline":direction.get("motion_timeline",{}),
                "visual_language":direction.get("visual_language","story_specific"),
            },
            "character_tracks":tracks,
        })
    return {"animation_schema_version":1,"frame_rate":FPS,
            "source_script_sha256":hashlib.sha256(json.dumps(script,sort_keys=True).encode()).hexdigest(),
            "character_registry":registry,"scenes":built}


def render_job(job_id):
    from pipeline.special_renderer_registry import (
        ensure_special_renderer_available, render_special_workflow_clips,
        special_video_provider_snapshot, special_renderer_output_name, special_renderer_for,
    )
    from pipeline.workflow_routing import video_provider_label
    job=load_job(job_id)
    generator_mode = job.get("special_generator_snapshot") or "An"
    ensure_special_renderer_available("whatif", generator_mode)
    provider_snapshot = special_video_provider_snapshot(generator_mode)
    renderer_label = video_provider_label("whatif", generator_mode, provider_snapshot)
    if not job["approvals"].get("script"): raise PermissionError("Creator script approval required.")
    # Guardian-authorized recovery may retry failed production stages in this same job.
    for retry_stage in ("audio", "render"):
        if job["stages"].get(retry_stage, {}).get("status") == "failed":
            stage(job_id, retry_stage, "waiting",
                  "Automatic recovery is retrying this failed stage; completed assets are retained.",
                  _explicit_retry=True)
            job = load_job(job_id)
    script=json.loads((folder(job_id)/"script"/"script.json").read_text())
    stage(job_id,"audio","running","Phonon narration with natural pauses, one-word-at-a-time synchronized captions, restrained music and SFX.")
    narration=_narration(job_id,script["narration"]); duration=_duration(narration)
    legacy_job=not job.get("video_profile") and not job.get("target_duration_seconds")
    target_duration=resolve_target_duration(job)
    if (job.get("video_profile") == "youtube_shorts"
            and int(job.get("duration_policy_version", 1) or 1) >= 2):
        # Policy v2 defines target duration as soft; measured narration may
        # exceed the target while remaining inside the explicit 90–180s bounds.
        duration = validate_story_audio_duration(duration, job)
    else:
        minimum_audio=55 if legacy_job else (SHORTS_MIN_AUDIO_SECONDS if target_duration>=170 else 55)
        # Older saved What If jobs have no v2 soft-target metadata. Preserve their
        # saved target for reporting, but allow the actual story narration to run
        # up to the platform ceiling instead of rejecting a valid 130-180s script.
        maximum_audio=(MAX_SHORTS_DURATION_SECONDS if legacy_job else
                       (min(target_duration,MAX_SHORTS_DURATION_SECONDS) if job.get("video_profile")=="youtube_shorts" else target_duration+30))
        if not minimum_audio<=duration<=maximum_audio: raise ValueError("What If narration duration must be "+str(minimum_audio)+"-"+str(maximum_audio)+" seconds for the saved job contract; got "+str(round(duration,2))+".")
    mix=_mix(job_id,narration,duration,script); stage(job_id,"audio","complete","Narration/music/SFX verified.")
    stage(job_id,"render","running","Preparing " + renderer_label + " scene generation.")
    plan=_plan(script,duration)
    renderer_id = special_renderer_for("whatif", generator_mode)
    renderer_name = special_renderer_output_name("whatif", generator_mode)
    render_dir=folder(job_id)/"render"/renderer_id; render_dir.mkdir(parents=True,exist_ok=True)
    concat=render_special_workflow_clips(
        job_id, "whatif", generator_mode, script, plan, render_dir,
        stage_callback=lambda _job_id, name, status, detail: stage(job_id,name,status,detail)
    )
    slug=re.sub(r"[^A-Za-z0-9_-]+","_",script["title"]).strip("_")[:70] or "What_If_Explainer"
    master=folder(job_id)/"final"/(slug+".mp4"); telegram=folder(job_id)/"final"/(slug+"_telegram.mp4")
    # Re-mux from cached verified renderer clips when a prior attempt stopped mid-finalization.
    for existing_output in (master, telegram):
        if existing_output.is_symlink():
            raise PermissionError("Unsafe existing final video path; refusing recovery.")
    ffmpeg=os.environ.get("MYTHVEIL_FFMPEG","ffmpeg")
    from pipeline.subtitle_engine import write_word_subtitles, write_srt_subtitles, word_subtitle_video_filter
    timeline_path=folder(job_id)/"audio"/"audio_timeline.json"
    subtitle_path=folder(job_id)/"audio"/"narration_words.ass"
    write_word_subtitles(timeline_path,subtitle_path,expected_text=script.get("narration"),audio_duration=duration)
    subtitle_srt=folder(job_id)/"audio"/"narration_words.srt"
    write_srt_subtitles(timeline_path,subtitle_srt,expected_text=script.get("narration"),audio_duration=duration)
    video_filter=word_subtitle_video_filter(subtitle_path)+",scale=1080:1920:flags=lanczos,format=yuv420p"
    subprocess.run([ffmpeg,"-y","-hide_banner","-loglevel","error","-f","concat","-safe","0","-i",str(concat),"-i",str(mix),"-vf",video_filter,"-map","0:v:0","-map","1:a:0","-c:v","libx264","-preset","veryfast","-crf","21","-r","24","-c:a","aac","-b:a","160k","-t",f"{duration:.3f}","-movflags","+faststart",str(master)],check=True,timeout=3600,capture_output=True)
    bitrate=max(450000,min(1800000,int(42000000*8/duration-128000)))
    subprocess.run([ffmpeg,"-y","-hide_banner","-loglevel","error","-i",str(master),"-map","0:v:0","-map","0:a:0","-c:v","libx264","-preset","veryfast","-b:v",str(bitrate),"-maxrate",str(int(bitrate*1.1)),"-bufsize",str(bitrate*2),"-pix_fmt","yuv420p","-r","24","-c:a","aac","-b:a","96k","-ac","2","-movflags","+faststart",str(telegram)],check=True,timeout=1800,capture_output=True)
    if not master.is_file() or master.stat().st_size<20000 or not telegram.is_file() or telegram.stat().st_size<20000 or telegram.stat().st_size>48000000: raise RuntimeError("What If MP4 size verification failed.")
    probe=shutil.which("ffprobe")
    if not probe: raise FileNotFoundError("ffprobe unavailable for What If media verification.")
    info=subprocess.run([probe,"-v","error","-show_entries","stream=codec_type,codec_name,width,height,r_frame_rate","-show_entries","format=duration","-of","json",str(master)],capture_output=True,text=True,check=True,timeout=60)
    media=json.loads(info.stdout); v=next((x for x in media["streams"] if x["codec_type"]=="video"),None); a=next((x for x in media["streams"] if x["codec_type"]=="audio"),None)
    master_duration=float(media.get("format",{}).get("duration",0) or 0)
    if not v or (v.get("codec_name"),v.get("width"),v.get("height"),v.get("r_frame_rate"))!=("h264",1080,1920,"24/1") or not a or a.get("codec_name")!="aac" or master_duration<=0 or master_duration>MAX_SHORTS_DURATION_SECONDS or abs(master_duration-duration)>0.75: raise RuntimeError("What If master media validation failed: duration/profile mismatch or exceeds the 180-second Shorts ceiling.")
    telegram_probe=subprocess.run([probe,"-v","error","-show_entries","stream=codec_type,codec_name,width,height,r_frame_rate","-show_entries","format=duration","-of","json",str(telegram)],capture_output=True,text=True,check=True,timeout=60)
    telegram_media=json.loads(telegram_probe.stdout); tv=next((x for x in telegram_media["streams"] if x["codec_type"]=="video"),None); ta=next((x for x in telegram_media["streams"] if x["codec_type"]=="audio"),None)
    telegram_duration=float(telegram_media.get("format",{}).get("duration",0) or 0)
    if (not tv or (tv.get("codec_name"),tv.get("width"),tv.get("height"),tv.get("r_frame_rate"))!=("h264",1080,1920,"24/1") or not ta or ta.get("codec_name")!="aac" or telegram_duration<=0 or telegram_duration>MAX_SHORTS_DURATION_SECONDS or abs(telegram_duration-master_duration)>0.75):
        raise RuntimeError("What If Telegram MP4 media validation failed.")
    job=load_job(job_id); job["outputs"].update({"video":str(master),"telegram_video":str(telegram),"video_bytes":master.stat().st_size,"telegram_video_bytes":telegram.stat().st_size,"duration_seconds":_duration(master),"subtitles":str(subtitle_path),"subtitle_sidecar":str(subtitle_srt),"subtitle_word_count":len(__import__("pipeline.subtitle_engine",fromlist=["word_events_from_timeline"]).word_events_from_timeline(timeline_path,expected_text=script.get("narration"),audio_duration=duration)),"subtitles_burned_in":True,"narration_timeline":str(timeline_path),"renderer":renderer_name,"video_provider_snapshot":provider_snapshot,"audio":str(mix)})
    save_job(job); stage(job_id,"render","complete",renderer_label + " scene clips and final media verified."); stage(job_id,"video_review","awaiting_approval","Final MP4 awaits creator review.")
    job=load_job(job_id); job["overall_status"]="awaiting_video_review"; save_job(job); return job


def script_review_text(job_id):
    job=load_job(job_id)
    script=json.loads((folder(job_id)/"script"/"script.json").read_text())
    research=json.loads((folder(job_id)/"research"/"research.json").read_text())
    lines=[
        "WHAT IF EXPLAINER — SCRIPT REVIEW",script["title"],
        "Premise: "+job["question"],
        f'References: {len(research["sources"])} | Narration: {script["word_count"]} words',
        "","BASELINE AND RESEARCH",
        str(research.get("short_answer",""))[:380],
        "Established baseline facts:",
    ]
    for item in research.get("known_facts",[])[:3]:
        lines.append("- "+str(item.get("claim",""))[:210]+" ["+", ".join(item.get("source_ids",[]))+"]")
    lines.append("Causal mechanism: "+" → ".join(str(x)[:110] for x in research.get("mechanism",[])[:4]))
    lines.append("Plausible scenario branches:")
    for branch in research.get("scenario_branches",[])[:3]:
        lines.append("- "+str(branch.get("scenario",""))[:180]
                     +" | Likelihood: "+str(branch.get("likelihood",""))[:100]
                     +" | Assumptions: "+", ".join(str(x)[:90] for x in branch.get("assumptions",[])[:2]))
    for label,key in (("Uncertainty","uncertainties"),("Counterpoint","counterpoints"),("Surprising angle","surprising_angles")):
        for item in research.get(key,[])[:2]:
            lines.append(label+": "+str(item)[:220])
    lines += ["","COMPLETE NARRATION",script["narration"],"","EVIDENCE LABELS"]
    for claim in script["claims"][:7]:
        lines.append("- ["+claim["classification"].replace("_"," ")+"] "+str(claim["claim"]))
    lines += ["","SOURCES"]
    for source in research["sources"][:8]:
        lines.append(f'{source["id"]}. {source["title"]} — {source["url"]}')
    from pipeline.workflow_routing import video_provider_label
    renderer_label = video_provider_label(
        "whatif", job.get("special_generator_snapshot") or "An",
        job.get("video_provider_snapshot")
    )
    lines += ["", "Approve the script to begin " + renderer_label + " production."]
    return "\n".join(lines)


def video_review_text(job_id):
    job=load_job(job_id)
    from pipeline.workflow_routing import video_provider_label
    script_path = folder(job_id)/"script"/"script.json"
    try:
        script_title = str(json.loads(script_path.read_text(encoding="utf-8")).get("title") or "").strip()
    except (OSError, ValueError, TypeError):
        script_title = ""
    display_title = script_title or str(job.get("title") or job.get("question") or "Untitled video").strip()
    renderer_label = video_provider_label(
        "whatif", job.get("special_generator_snapshot") or "An",
        job.get("video_provider_snapshot")
    )
    return (
        "WHAT IF EXPLAINER — FINAL VIDEO REVIEW\nTitle: " + display_title + "\nTopic: " + job["question"]
        + f'\nDuration: {job["outputs"].get("duration_seconds",0):.1f} seconds'
        + "\nVisuals: " + renderer_label + " scenes with recurring comparison motifs, moving props and a topic-specific guide"
        + "\nAudio: sentence-paced narration with natural pauses, cinematic music and timed SFX. "
          "Subtitles: burned in and synchronized to the narration timeline."
        + "\nApprove only if the complete MP4 is correct."
    )
