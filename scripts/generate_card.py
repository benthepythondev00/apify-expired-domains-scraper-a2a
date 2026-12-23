#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for Expired Domains Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~expired-domains-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/expired-domains-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "expired-domains-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "expired-domains-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-expired-domains-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-expired-domains-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "expireddomains.search_domains"
SKILL_SUMMARY_ID = "expireddomains.domain_summary"

MAX_URLS = 20
MAX_TLDS = 20
MAX_RESULTS = 500
DEFAULT_MAX_RESULTS = 50
MIN_BACKLINKS = 0
MAX_BACKLINKS = 1_000_000
MIN_AGE_YEARS = 0
MAX_AGE_YEARS = 50
MIN_LENGTH = 1
MAX_LENGTH = 63
MIN_PAGES = 1
MAX_PAGES = 20
DEFAULT_LISTING_URL = "https://www.expireddomains.net/deleted-domains/"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "expired-domains-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "urls": {
                "type": "array",
                "items": {"type": "string", "maxLength": 500},
                "maxItems": MAX_URLS,
                "default": [DEFAULT_LISTING_URL],
                "description": (
                    "ExpiredDomains.net listing URLs such as https://www.expireddomains.net/deleted-com-domains/ "
                    "or listing paths such as /deleted-domains/. Filtered search pages are supported. Up to 20 "
                    "URLs per run; omitted or empty uses the deleted domains listing. Only expireddomains.net "
                    "hosts are accepted."
                ),
            },
            "maxResults": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_RESULTS,
                "default": DEFAULT_MAX_RESULTS,
                "description": (
                    "Maximum domains returned per listing URL, 1 to 500. Without filters the Actor reads the "
                    "first page (25 domains); with filters it reads further pages until this many domains match."
                ),
            },
            "tlds": {
                "type": "array",
                "items": {"type": "string", "maxLength": 16},
                "uniqueItems": True,
                "maxItems": MAX_TLDS,
                "description": (
                    "Keep only these TLD endings, with or without a leading dot, for example com, net, org or io. "
                    "Up to 20 entries. Omit or pass an empty list to keep every TLD. The Console prefills com, "
                    "but this A2A server sends only the fields present in the request."
                ),
            },
            "minBacklinks": {
                "type": "integer",
                "minimum": MIN_BACKLINKS,
                "maximum": MAX_BACKLINKS,
                "description": (
                    "Keep only domains with at least this many backlinks (Majestic count from the listing). "
                    "Domains without a count are dropped."
                ),
            },
            "minDomainAgeYears": {
                "type": "integer",
                "minimum": MIN_AGE_YEARS,
                "maximum": MAX_AGE_YEARS,
                "description": (
                    "Keep only domains whose first-seen year is at least this many years old. Domains without a "
                    "first-seen year are dropped."
                ),
            },
            "maxLength": {
                "type": "integer",
                "minimum": MIN_LENGTH,
                "maximum": MAX_LENGTH,
                "description": (
                    "Keep only domains whose name without the TLD has at most this many characters, 1 to 63."
                ),
            },
            "excludeHyphens": {
                "type": "boolean",
                "description": "Drop domains with a hyphen in the name.",
            },
            "excludeNumbers": {
                "type": "boolean",
                "description": "Drop domains with a digit in the name.",
            },
            "maxPages": {
                "type": "integer",
                "minimum": MIN_PAGES,
                "maximum": MAX_PAGES,
                "description": (
                    "Maximum listing pages of 25 domains to read per URL, 1 to 20. Defaults to 1 without filters "
                    "and 20 with filters."
                ),
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One expired domain row with fields domain, domain_tld, backlinks, domain_pop, "
                        "archive_birth_year, archive_crawl_results, dmoz, registered_tlds, related_domains, "
                        "dropped, whois_status, tld_status and source. Metrics the listing or fallback feed "
                        "does not report are null. source is public-listing or public-feed."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "domain_count": {"type": "integer"},
                    "unique_domain_count": {"type": "integer"},
                    "tld_count": {"type": "integer"},
                    "by_tld": {"type": "object"},
                    "by_source": {"type": "object"},
                    "by_whois_status": {"type": "object"},
                    "with_backlinks_count": {"type": "integer"},
                    "with_domain_pop_count": {"type": "integer"},
                    "with_archive_birth_year_count": {"type": "integer"},
                    "with_archive_crawl_results_count": {"type": "integer"},
                    "with_registered_tlds_count": {"type": "integer"},
                    "with_related_domains_count": {"type": "integer"},
                    "with_dropped_count": {"type": "integer"},
                    "with_tld_status_count": {"type": "integer"},
                    "dmoz_count": {"type": "integer"},
                    "backlinks_total": {"type": "integer"},
                    "backlinks_average": {"type": ["number", "null"]},
                    "backlinks_median": {"type": ["number", "null"]},
                    "backlinks_max": {"type": ["integer", "null"]},
                    "domain_pop_total": {"type": "integer"},
                    "domain_pop_average": {"type": ["number", "null"]},
                    "domain_pop_median": {"type": ["number", "null"]},
                    "domain_pop_max": {"type": ["integer", "null"]},
                    "oldest_archive_birth_year": {"type": ["integer", "null"]},
                    "newest_archive_birth_year": {"type": ["integer", "null"]},
                    "average_archive_birth_year": {"type": ["number", "null"]},
                    "registered_tlds_total": {"type": "integer"},
                    "related_domains_total": {"type": "integer"},
                    "top_domains_by_backlinks": {"type": "array", "items": {"type": "object"}},
                    "note": {"type": "string"},
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Find expired and deleted domains with backlinks, Domain Pop and archive age",
            "description": (
                "Scrape ExpiredDomains.net listing pages and return one structured row per expired domain. Maps "
                "directly to the Apify Actor input schema: urls (up to 20 ExpiredDomains.net listing URLs or "
                "paths, default deleted domains), maxResults (1 to 500 per URL, default 50), tlds (up to 20 "
                "endings), minBacklinks (0 to 1000000), minDomainAgeYears (0 to 50), maxLength (1 to 63), "
                "excludeHyphens, excludeNumbers and maxPages (1 to 20). Rows carry domain, domain_tld, "
                "backlinks, domain_pop, archive_birth_year, archive_crawl_results, dmoz, registered_tlds, "
                "related_domains, dropped, whois_status, tld_status and source. Falls back to live public "
                "expired-domain feeds when the listing is login-walled or matches no filter."
            ),
            "tags": [
                "expired-domains",
                "deleted-domains",
                "domain-research",
                "seo",
                "backlinks",
                "domains",
                "domain-investing",
                "drop-catching",
                "lead-generation",
                "apify",
                "web-scraping",
            ],
            "examples": [
                "Find expired .com domains with at least 100 backlinks from https://www.expireddomains.net/deleted-com-domains/, maxResults 50",
                "Scrape short deleted .com domains from /deleted-com-domains/, no hyphens, no digits, maxLength 15",
                '{"urls": ["https://www.expireddomains.net/deleted-com-domains/"], "maxResults": 50, "minBacklinks": 100}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize expired domain candidates by backlinks, TLD, WHOIS status and archive age",
            "description": (
                "Run the same expired domain search and return deterministic aggregates computed only from the "
                "returned rows: domain_count, unique_domain_count, tld_count, by_tld, by_source, by_whois_status, "
                "coverage counts for each metric, backlinks and Domain Pop totals, averages, medians and maxima, "
                "oldest/newest/average archive birth year, registered TLD and related domain totals, and the top "
                "10 domains by backlinks. No figure is estimated or invented; metrics are starting signals, not "
                "an availability, trademark or spam check."
            ),
            "tags": [
                "expired-domains",
                "domain-research",
                "seo",
                "backlinks",
                "statistics",
                "domain-portfolio",
                "whois-status",
                "archive-age",
                "lead-qualification",
                "apify",
            ],
            "examples": [
                "Summarize backlinks and TLD breakdown for expired .com domains from https://www.expireddomains.net/deleted-com-domains/",
                "Expired domain statistics for /deleted-domains/, minBacklinks 100, maxResults 100",
                '{"skill": "expireddomains.domain_summary", "urls": ["https://www.expireddomains.net/deleted-com-domains/"], "minBacklinks": 100}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_domains",
                    "description": (
                        "Scrape ExpiredDomains.net listing pages and return expired domain rows with backlinks, "
                        "Domain Pop, archive birth year, drop and WHOIS status, with TLD, backlink, age, length "
                        "and character filters applied before saving."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "domain_summary",
                    "description": (
                        "Aggregate returned expired domain rows into backlink and Domain Pop statistics, TLD, "
                        "source and WHOIS status counts, archive age range and the top domains by backlinks."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for Expired Domains Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/expired-domains-scraper-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
