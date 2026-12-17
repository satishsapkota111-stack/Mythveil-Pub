"""Broad, domain-targeted discovery sources shared by Mythveil idea generators."""
from __future__ import annotations

import concurrent.futures
import re
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from urllib.parse import urlparse

# Curated publisher domains deliberately span independent disciplines and
# institutions. These are discovery leads, not an endorsement or a whitelist
# for factual claims; downstream research still verifies evidence.
DOMAIN_GROUPS = (
    ("science_space_health", "scientific discoveries space medicine biology research",
     ("nature.com", "science.org", "pnas.org", "scientificamerican.com",
      "livescience.com", "phys.org", "nasa.gov", "noaa.gov", "nih.gov",
      "who.int", "cdc.gov", "eurekalert.org")),
    ("history_archaeology_culture", "history archaeology anthropology culture discoveries",
     ("smithsonianmag.com", "history.com", "britannica.com", "nationalgeographic.com",
      "worldhistory.org", "archaeology.org", "unesco.org", "loc.gov",
      "metmuseum.org", "historyextra.com", "ancient-origins.net")),
    ("nature_wildlife_environment", "wildlife animal behavior ecology conservation environment",
     ("mongabay.com", "iucn.org", "audubon.org", "nationalgeographic.com",
      "earth.org", "wwf.org", "fao.org", "noaa.gov", "usgs.gov",
      "birdlife.org", "conservation.org")),
    ("technology_engineering_invention", "technology engineering inventions computing infrastructure",
     ("spectrum.ieee.org", "technologyreview.com", "arstechnica.com", "wired.com",
      "theverge.com", "ieee.org", "nist.gov", "acm.org", "arxiv.org",
      "newscientist.com", "engineering.com")),
    ("society_psychology_economics", "psychology human behavior society economics demographics",
     ("pewresearch.org", "ourworldindata.org", "brookings.edu", "oecd.org",
      "worldbank.org", "imf.org", "un.org", "apa.org", "psycnet.apa.org",
      "theconversation.com", "hbr.org")),
    ("global_regional_news", "international local regional community news reports",
     ("aljazeera.com", "dw.com", "france24.com", "bbc.com", "theguardian.com",
      "apnews.com", "reuters.com", "africanews.com", "scmp.com", "japantimes.co.jp",
      "koreaherald.com", "koreatimes.co.kr", "thehindu.com", "abc.net.au")),
    ("culture_arts_entertainment", "art music film literature design architecture food culture",
     ("artnews.com", "hyperallergic.com", "theartnewspaper.com", "pitchfork.com",
      "variety.com", "hollywoodreporter.com", "lithub.com", "lrb.co.uk",
      "dezeen.com", "archdaily.com", "atlasobscura.com", "smithsonianmag.com")),
    ("open_archives_and_museums", "archives historical collections artifacts maps manuscripts museums",
     ("archive.org", "loc.gov", "europeana.eu", "dp.la", "collections.vam.ac.uk",
      "metmuseum.org", "britishmuseum.org", "rijksmuseum.nl", "getty.edu",
      "digital.nls.uk", "nationalarchives.gov.uk")),
    ("public_data_and_explainers", "public datasets statistics explainers data visualization",
     ("data.gov", "data.europa.eu", "data.worldbank.org", "ourworldindata.org",
      "data.un.org", "data.oecd.org", "statista.com", "visualcapitalist.com",
      "gapminder.org", "kaggle.com")),
    ("maker_technology_communities", "engineering maker projects software open source inventions",
     ("hackaday.com", "instructables.com", "makezine.com", "github.blog",
      "stackoverflow.blog", "arstechnica.com", "hackster.io", "tomshardware.com",
      "opensource.com", "theregister.com")),
    ("nature_exploration_outdoors", "exploration geography geology oceans travel outdoors",
     ("atlasobscura.com", "earthobservatory.nasa.gov", "nationalgeographic.com",
      "oceanexplorer.noaa.gov", "usgs.gov", "geology.com", "caves.org",
      "birdlife.org", "mongabay.com", "explorersweb.com")),
)


def _fetch(url):
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "Mythveil-IdeaDiscovery/1.0",
                 "Accept": "application/rss+xml, application/xml, text/xml"},
    )
    with urllib.request.urlopen(request, timeout=16) as response:
        return response.read(1_200_000)


def _domain(url):
    host = (urlparse(str(url)).hostname or "").lower()
    return host[4:] if host.startswith("www.") else host


def _parse_feed(raw, group_name, max_items):
    root = ET.fromstring(raw)
    found = []
    for item in root.findall(".//item"):
        title = re.sub(r"\s+", " ", (item.findtext("title") or "")).strip()
        link = (item.findtext("link") or "").strip()
        source_node = item.find("source")
        publisher = (source_node.text or "").strip() if source_node is not None else ""
        publisher_url = source_node.attrib.get("url", "") if source_node is not None else ""
        domain = _domain(publisher_url) or _domain(link)
        if not title or not link:
            continue
        found.append({
            "title": title[:240],
            "url": link,
            "source": publisher or domain or "Google News domain search",
            "source_domain": domain,
            "search_group": group_name,
        })
        if len(found) >= max_items:
            break
    return found


def collect_idea_signals(query="", fetch=None, per_group=3):
    """Search eleven publisher-domain clusters concurrently; fail open per cluster."""
    fetch = fetch or _fetch
    query = re.sub(r"\s+", " ", str(query or "")).strip()
    signals = []
    errors = []

    def retrieve(group):
        name, group_terms, domains = group
        site_filter = " OR ".join("site:" + domain for domain in domains)
        terms = " ".join(part for part in (query, group_terms) if part)
        search_query = terms + " (" + site_filter + ")"
        params = urllib.parse.urlencode({
            "q": search_query, "hl": "en", "gl": "US", "ceid": "US:en",
        })
        url = "https://news.google.com/rss/search?" + params
        return name, _parse_feed(fetch(url), name, max(1, int(per_group)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(DOMAIN_GROUPS)) as pool:
        futures = {pool.submit(retrieve, group): group[0] for group in DOMAIN_GROUPS}
        for future in concurrent.futures.as_completed(futures):
            group_name = futures[future]
            try:
                name, items = future.result()
                signals.extend(items)
            except Exception as exc:
                errors.append(group_name + ": " + type(exc).__name__)

    # Keep multiple independent publishers and avoid a single host dominating.
    unique = []
    seen_urls = set()
    per_domain = {}
    for item in signals:
        url_key = item["url"].split("#", 1)[0]
        domain = item.get("source_domain") or _domain(item["url"])
        if not url_key or url_key in seen_urls:
            continue
        if domain and per_domain.get(domain, 0) >= 2:
            continue
        seen_urls.add(url_key)
        if domain:
            per_domain[domain] = per_domain.get(domain, 0) + 1
        unique.append(item)
    return unique[:len(DOMAIN_GROUPS) * max(1, int(per_group))], errors


def format_idea_signals(signals, limit=18):
    lines = []
    for index, item in enumerate(signals[:limit], 1):
        publisher = item.get("source") or item.get("source_domain") or "Publisher"
        domain = item.get("source_domain") or "domain unavailable"
        lines.append(
            str(index) + ". [" + str(item.get("search_group", "discovery")) + "] "
            + str(item.get("title", ""))[:220] + " — " + str(publisher)[:100]
            + " (" + str(domain)[:100] + ") " + str(item.get("url", ""))[:500]
        )
    return lines
