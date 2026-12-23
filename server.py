#!/usr/bin/env python3
"""A2A v1.0 Agent Card and JSON-RPC server for the Expired Domains Scraper Apify Actor.

Serves the Agent-to-Agent discovery files and a working JSON-RPC 2.0 binding that
executes the public Apify Actor benthepythondev/expired-domains-scraper and returns
expired domain rows or deterministic candidate summaries as A2A task artifacts.

Routes:
    GET  /.well-known/agent-card.json   A2A v1.0 AgentCard
    GET  /.well-known/agents.json       agents.json catalog (array of agents)
    POST /a2a                           A2A JSON-RPC 2.0 binding
    GET  /health                        health check
    GET  /                              endpoint index

Environment:
    APIFY_TOKEN          Apify API token used to run the Actor (required for searches)
    A2A_PUBLIC_URL       public origin for advertised URLs, e.g. https://agent.example.com
    APIFY_BASE_URL       override the Apify API base (default https://api.apify.com)
    A2A_ACTOR_ID         override the Actor id (default benthepythondev~expired-domains-scraper)
    A2A_BEARER_TOKEN     when set, POST /a2a requires Authorization: Bearer <token>
    A2A_RUN_TIMEOUT      seconds to wait for an Actor run (default 240)
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import hmac
import json
import os
import pathlib
import re
import sys
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = pathlib.Path(__file__).resolve().parent
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

PRODUCT_URL = "https://apify.com/benthepythondev/expired-domains-scraper"
DEFAULT_ACTOR = "benthepythondev~expired-domains-scraper"
DEFAULT_APIFY_BASE = "https://api.apify.com"
A2A_VERSION = "1.0"
MAX_BODY_BYTES = 1_000_000
MAX_TASKS = 500
MAX_DATASET_ITEMS = 10_000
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
LISTING_HOSTS = ("expireddomains.net", "www.expireddomains.net")
TLD_STOP_TOKENS = {
    "minbacklinks",
    "mindomainageyears",
    "maxlength",
    "maxpages",
    "maxresults",
    "excludehyphens",
    "excludenumbers",
    "urls",
}

SKILL_SEARCH = "expireddomains.search_domains"
SKILL_SUMMARY = "expireddomains.domain_summary"
SKILL_IDS = (SKILL_SEARCH, SKILL_SUMMARY)

ALLOWED_INPUT_KEYS = (
    "urls",
    "maxResults",
    "tlds",
    "minBacklinks",
    "minDomainAgeYears",
    "maxLength",
    "excludeHyphens",
    "excludeNumbers",
    "maxPages",
)

TERMINAL_STATES = {
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
}
TASK_STATES = {
    "TASK_STATE_SUBMITTED",
    "TASK_STATE_WORKING",
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
    "TASK_STATE_INPUT_REQUIRED",
    "TASK_STATE_AUTH_REQUIRED",
}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class A2AError(Exception):
    def __init__(self, code: int, message: str, reason: str = "", metadata: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.reason = reason
        self.metadata = metadata or {}


class InvalidParams(A2AError):
    def __init__(self, message: str, metadata: dict | None = None):
        super().__init__(-32602, message, "INVALID_PARAMS", metadata)


class ConfigError(Exception):
    pass


class ApifyRunError(Exception):
    pass


class TaskCanceled(Exception):
    def __init__(self, run_id: str = ""):
        super().__init__("task canceled")
        self.run_id = run_id


def _rpc_error(rpc_id, code: int, message: str, reason: str = "", metadata: dict | None = None) -> dict:
    err: dict = {"code": code, "message": message}
    if reason:
        err["data"] = [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
                "metadata": metadata or {},
            }
        ]
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}


def _agent_message(text: str, task_id: str, context_id: str) -> dict:
    return {
        "messageId": uuid.uuid4().hex,
        "role": "ROLE_AGENT",
        "taskId": task_id,
        "contextId": context_id,
        "parts": [{"text": text, "mediaType": "text/plain"}],
    }


# ---- Input parsing ------------------------------------------------------------------------------------------------


def _maybe_json(text: str):
    text = (text or "").strip()
    if not text or text[0] not in "[{":
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _normalize_listing_url(value) -> str | None:
    """Return a canonical https://www.expireddomains.net listing URL, or None when invalid."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > 500 or any(ord(ch) < 32 for ch in text):
        return None
    if text.startswith("/"):
        text = "https://www.expireddomains.net" + text
    elif not text.startswith(("http://", "https://")) and text.startswith(("expireddomains.net/", "www.expireddomains.net/")):
        text = "https://" + text
    parsed = urlparse(text)
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or host not in LISTING_HOSTS:
        return None
    if parsed.username or parsed.password:
        return None
    path = parsed.path or "/"
    if not path.startswith("/") or path == "/":
        return None
    clean = "https://www.expireddomains.net" + path
    if parsed.query:
        clean += "?" + parsed.query
    return clean


def _parse_text(text: str) -> dict:
    """Deterministically extract listing URLs, TLDs and filter limits from plain text."""
    raw = text or ""
    low = raw.lower()
    out: dict = {}

    spans: list[tuple[int, int]] = []
    urls: list[str] = []
    patterns = (
        r"(?:https?://)?(?:www\.)?expireddomains\.net/[^\s\"'<>;,)]*",
        r"(?<![\w:/])/(?:deleted|expired)[a-z0-9-]*domains/?[^\s\"'<>;,)]*",
    )
    for pattern in patterns:
        for match in re.finditer(pattern, raw, flags=re.I):
            clean = match.group(0).strip().rstrip(".,);")
            normalized = _normalize_listing_url(clean)
            spans.append(match.span())
            if normalized and normalized not in urls:
                urls.append(normalized)
    if urls:
        out["urls"] = urls[:MAX_URLS]

    stripped_chars = list(raw)
    for start, end in spans:
        for idx in range(start, min(end, len(stripped_chars))):
            stripped_chars[idx] = " "
    stripped = "".join(stripped_chars)
    low = stripped.lower()

    limit = re.search(r"\bmax(?:imum)?\s*(?:results?|domains?)\s*[:=]?\s*(\d{1,3})\b", low)
    if not limit:
        limit = re.search(
            r"\b(\d{1,3})\s+(?:(?!years?\b|yrs?\b|tlds?\b|characters?\b|chars?\b|pages?\b)[a-z0-9.-]+\s+){0,3}(?:domains?|results?|rows?)\b",
            low,
        )
    if limit:
        out["maxResults"] = int(limit.group(1))

    tokens: list[str] = []
    explicit_tlds = re.search(
        r"\btlds?\s*(?:[:=]\s*|\s+(?:of|like|such as)\s+)((?:\.?[a-z]{2,15})(?:\s*(?:,|and|/)\s*\.?[a-z]{2,15})*)",
        low,
    )
    if explicit_tlds:
        tokens = re.split(r"\s*(?:,|and|/)\s*", explicit_tlds.group(1).strip())
    else:
        single = re.search(r"\bonly\s+(?:\.([a-z]{2,15})|([a-z]{2,15})\s+domains?)\b", low)
        if not single:
            single = re.search(r"\.([a-z]{2,15})\s+domains?\b", low)
        if single:
            token = next((group for group in single.groups() if group), None)
            if token:
                tokens = [token]
    tlds: list[str] = []
    for token in tokens:
        tld = token.strip().lstrip(".").lower()
        if tld and tld not in TLD_STOP_TOKENS and tld not in tlds:
            tlds.append(tld)
    if tlds:
        out["tlds"] = tlds[:MAX_TLDS]

    min_backlinks = None
    for pattern in (
        r"\bmin(?:imum)?\s*backlinks?\s*[:=]?\s*(\d{1,7})\b",
        r"\bat\s+least\s+(\d{1,7})\s+backlinks?\b",
        r"\b(\d{1,7})\+?\s+(?:or\s+more\s+)?backlinks?\b",
    ):
        found = re.search(pattern, low)
        if found:
            min_backlinks = int(found.group(1))
            break
    if min_backlinks is not None:
        out["minBacklinks"] = min_backlinks

    min_age = None
    for pattern in (
        r"\bmin(?:imum)?\s*(?:domain\s*)?age(?:\s*years?)?\s*[:=]?\s*(\d{1,2})\b",
        r"\b(?:at\s+least|over|older\s+than)\s+(\d{1,2})\s*\+?\s*(?:years?|yrs?)(?:\s+old)?\b",
        r"\b(\d{1,2})\+?\s*(?:years?|yrs?)\s+old\b",
    ):
        found = re.search(pattern, low)
        if found:
            min_age = int(found.group(1))
            break
    if min_age is not None:
        out["minDomainAgeYears"] = min_age

    max_length = None
    for pattern in (
        r"\bmax(?:imum)?\s*(?:name\s*)?length\s*[:=]?\s*(\d{1,2})\b",
        r"\bup\s+to\s+(\d{1,2})\s+(?:characters?|chars?)\b",
        r"\b(\d{1,2})\s*(?:characters?|chars?)\s*(?:or\s+(?:fewer|less|shorter)|max(?:imum)?)\b",
    ):
        found = re.search(pattern, low)
        if found:
            max_length = int(found.group(1))
            break
    if max_length is not None:
        out["maxLength"] = max_length

    if re.search(r"\b(?:no|without|exclude)\s+hyphens?\b|\bhyphen[- ]free\b", low):
        out["excludeHyphens"] = True
    if re.search(r"\b(?:no|without|exclude)\s+(?:digits|numbers)\b|\bdigit[- ]free\b|\bnumbers?[- ]free\b", low):
        out["excludeNumbers"] = True

    pages = re.search(r"\bmax(?:imum)?\s*pages?\s*[:=]?\s*(\d{1,2})\b", low)
    if pages:
        out["maxPages"] = int(pages.group(1))
    return out


def _wants_summary(text: str) -> bool:
    low = (text or "").lower()
    keywords = (
        "summary",
        "summarize",
        "summarise",
        "statistics",
        "stats",
        "breakdown",
        "distribution",
        "average backlinks",
        "median backlinks",
        "mean backlinks",
        "how many domains",
        "by tld",
        "tld breakdown",
        "whois status breakdown",
        "source breakdown",
        "archive birth year",
        "oldest domain",
        "newest domain",
        "backlink stats",
        "domain stats",
    )
    return any(k in low for k in keywords)


def parse_intent(message: dict) -> tuple[str, dict]:
    """Return (skill_id, raw_input) from an A2A Message."""
    data: dict = {}
    texts: list[str] = []
    for part in message.get("parts") or []:
        if not isinstance(part, dict):
            continue
        if isinstance(part.get("data"), dict):
            data.update(part["data"])
        elif isinstance(part.get("text"), str):
            texts.append(part["text"])
    text = " ".join(texts).strip()

    skill = data.pop("skill", None) or data.pop("skillId", None)
    if isinstance(data.get("arguments"), dict):
        args = dict(data.pop("arguments"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "arguments"})
        data = args
    elif isinstance(data.get("input"), dict):
        args = dict(data.pop("input"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "input"})
        data = args

    if text:
        parsed = _maybe_json(text)
        if isinstance(parsed, dict):
            if isinstance(parsed.get("skill"), str) and not skill:
                skill = parsed.pop("skill")
            merged = dict(parsed)
            merged.update(data)
            data = merged
        else:
            for key, value in _parse_text(text).items():
                data.setdefault(key, value)

    if skill is None:
        skill = SKILL_SUMMARY if (text and _wants_summary(text)) else SKILL_SEARCH
    if not isinstance(skill, str) or skill not in SKILL_IDS:
        raise InvalidParams(
            f"unknown skill: {skill!r}; supported skills: {', '.join(SKILL_IDS)}",
            {"skill": str(skill)},
        )
    return skill, data


def _int_field(raw: dict, field: str, default: int, minimum: int, maximum: int) -> int:
    value = raw.get(field, default)
    if value is None:
        return default
    if isinstance(value, str) and value.strip().isdigit():
        value = int(value.strip())
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidParams(f"{field} must be an integer from {minimum} to {maximum}", {"field": field})
    if value < minimum or value > maximum:
        raise InvalidParams(f"{field} must be between {minimum} and {maximum}", {"field": field})
    return value


def _optional_int(raw: dict, field: str, minimum: int, maximum: int) -> int | None:
    value = raw.get(field)
    if value is None:
        return None
    if isinstance(value, str) and value.strip().isdigit():
        value = int(value.strip())
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidParams(f"{field} must be an integer from {minimum} to {maximum}", {"field": field})
    if value < minimum or value > maximum:
        raise InvalidParams(f"{field} must be between {minimum} and {maximum}", {"field": field})
    return value


def build_actor_input(raw: dict) -> dict:
    if not isinstance(raw, dict):
        raise InvalidParams("input must be a JSON object")
    unknown = [k for k in raw if k not in ALLOWED_INPUT_KEYS]
    if unknown:
        raise InvalidParams(
            f"unknown input field(s): {', '.join(sorted(map(str, unknown)))}",
            {"allowed": list(ALLOWED_INPUT_KEYS)},
        )

    raw_urls = raw.get("urls")
    if raw_urls is None:
        raw_list: list = []
    elif isinstance(raw_urls, str):
        raw_list = [raw_urls]
    elif isinstance(raw_urls, list):
        raw_list = raw_urls
    else:
        raise InvalidParams("urls must be a listing URL or an array of listing URLs", {"field": "urls"})
    if len(raw_list) > MAX_URLS:
        raise InvalidParams(f"urls supports at most {MAX_URLS} entries", {"field": "urls"})
    urls: list[str] = []
    for entry in raw_list:
        if not isinstance(entry, str):
            raise InvalidParams("urls entries must be strings", {"field": "urls"})
        if not entry.strip():
            continue
        normalized = _normalize_listing_url(entry)
        if normalized is None:
            raise InvalidParams(
                "urls entries must be ExpiredDomains.net listing URLs or paths such as "
                "https://www.expireddomains.net/deleted-com-domains/",
                {"field": "urls"},
            )
        if normalized not in urls:
            urls.append(normalized)
    if not urls:
        urls = [DEFAULT_LISTING_URL]

    max_results = _int_field(raw, "maxResults", DEFAULT_MAX_RESULTS, 1, MAX_RESULTS)

    raw_tlds = raw.get("tlds")
    tlds: list[str] = []
    if raw_tlds is not None:
        if isinstance(raw_tlds, str):
            raw_tlds = raw_tlds.split(",")
        if not isinstance(raw_tlds, list):
            raise InvalidParams("tlds must be an array of TLD strings or a comma-separated string", {"field": "tlds"})
        if len(raw_tlds) > MAX_TLDS:
            raise InvalidParams(f"tlds supports at most {MAX_TLDS} entries", {"field": "tlds"})
        for entry in raw_tlds:
            if not isinstance(entry, str):
                raise InvalidParams("tlds entries must be strings", {"field": "tlds"})
            tld = entry.strip().lstrip(".").lower()
            if not tld:
                continue
            if not re.fullmatch(r"[a-z0-9]{2,15}", tld):
                raise InvalidParams(
                    "tlds entries must be 2 to 15 letters or digits, with or without a leading dot",
                    {"field": "tlds"},
                )
            if tld not in tlds:
                tlds.append(tld)

    min_backlinks = _optional_int(raw, "minBacklinks", MIN_BACKLINKS, MAX_BACKLINKS)
    min_age = _optional_int(raw, "minDomainAgeYears", MIN_AGE_YEARS, MAX_AGE_YEARS)
    max_length = _optional_int(raw, "maxLength", MIN_LENGTH, MAX_LENGTH)
    max_pages = _optional_int(raw, "maxPages", MIN_PAGES, MAX_PAGES)

    result: dict = {"urls": urls, "maxResults": max_results}
    if tlds:
        result["tlds"] = tlds
    if min_backlinks is not None:
        result["minBacklinks"] = min_backlinks
    if min_age is not None:
        result["minDomainAgeYears"] = min_age
    if max_length is not None:
        result["maxLength"] = max_length
    for key in ("excludeHyphens", "excludeNumbers"):
        value = raw.get(key)
        if value is None:
            continue
        if not isinstance(value, bool):
            raise InvalidParams(f"{key} must be a boolean", {"field": key})
        result[key] = value
    if max_pages is not None:
        result["maxPages"] = max_pages
    return result


# ---- Deterministic aggregation over returned rows ------------------------------------------------------------------


def _domain_rows(items: list) -> list[dict]:
    """Keep only real domain rows; drop non-dict entries, the no_results marker and rows without a domain."""
    rows = []
    for row in items:
        if not isinstance(row, dict):
            continue
        if row.get("status") == "no_results":
            continue
        domain = str(row.get("domain") or "").strip().lower()
        if not domain or "." not in domain:
            continue
        rows.append(row)
    return rows


def _int_value(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip().replace(",", "")
        if text and text.lstrip("-").isdigit():
            return int(text)
    return None


def _label(row: dict, key: str) -> str:
    value = row.get(key)
    if value is None:
        return "unknown"
    text = str(value).strip()
    return text or "unknown"


def _tld_label(row: dict) -> str:
    tld = str(row.get("domain_tld") or "").strip().lstrip(".").lower()
    if tld:
        return tld
    domain = str(row.get("domain") or "").strip().lower()
    return domain.rsplit(".", 1)[-1] if "." in domain else "unknown"


def _counts(counter: Counter, limit: int | None = None) -> dict:
    ordered = sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))
    if limit is not None:
        ordered = ordered[:limit]
    return dict(ordered)


def _median(values: list[int]):
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return round((ordered[mid - 1] + ordered[mid]) / 2, 1)


def _average(values: list[int]):
    if not values:
        return None
    return round(sum(values) / len(values), 1)


def summarize_domains(items: list) -> dict:
    rows = _domain_rows(items)
    unique_domains: set[str] = set()
    tlds: Counter = Counter()
    sources: Counter = Counter()
    whois_statuses: Counter = Counter()
    backlinks: list[int] = []
    domain_pop: list[int] = []
    birth_years: list[int] = []
    crawl_results: list[int] = []
    registered_tlds: list[int] = []
    related_domains: list[int] = []
    with_dropped = 0
    with_tld_status = 0
    dmoz_count = 0

    for row in rows:
        unique_domains.add(str(row.get("domain") or "").strip().lower())
        tlds[_tld_label(row)] += 1
        sources[_label(row, "source")] += 1
        whois = str(row.get("whois_status") or "").strip()
        if whois:
            whois_statuses[whois] += 1
        if str(row.get("dropped") or "").strip():
            with_dropped += 1
        if isinstance(row.get("tld_status"), dict) and row["tld_status"]:
            with_tld_status += 1
        if str(row.get("dmoz") or "").strip():
            dmoz_count += 1
        for key, bucket in (
            ("backlinks", backlinks),
            ("domain_pop", domain_pop),
            ("archive_birth_year", birth_years),
            ("archive_crawl_results", crawl_results),
            ("registered_tlds", registered_tlds),
            ("related_domains", related_domains),
        ):
            number = _int_value(row.get(key))
            if number is not None:
                bucket.append(number)

    top_domains = []
    for row in rows:
        bl = _int_value(row.get("backlinks"))
        if bl is None:
            continue
        top_domains.append(
            {
                "domain": str(row.get("domain") or "").strip().lower(),
                "domain_tld": _tld_label(row),
                "backlinks": bl,
                "domain_pop": _int_value(row.get("domain_pop")),
                "archive_birth_year": _int_value(row.get("archive_birth_year")),
            }
        )
    top_domains.sort(key=lambda item: (-item["backlinks"], item["domain"]))
    deduped_top = []
    seen_top: set[str] = set()
    for item in top_domains:
        if item["domain"] in seen_top:
            continue
        seen_top.add(item["domain"])
        deduped_top.append(item)
        if len(deduped_top) >= 10:
            break
    top_domains = deduped_top

    return {
        "domain_count": len(rows),
        "unique_domain_count": len(unique_domains),
        "tld_count": len(tlds),
        "by_tld": _counts(tlds, 15),
        "by_source": _counts(sources, 15),
        "by_whois_status": _counts(whois_statuses, 15),
        "with_backlinks_count": len(backlinks),
        "with_domain_pop_count": len(domain_pop),
        "with_archive_birth_year_count": len(birth_years),
        "with_archive_crawl_results_count": len(crawl_results),
        "with_registered_tlds_count": len(registered_tlds),
        "with_related_domains_count": len(related_domains),
        "with_dropped_count": with_dropped,
        "with_tld_status_count": with_tld_status,
        "dmoz_count": dmoz_count,
        "backlinks_total": sum(backlinks),
        "backlinks_average": _average(backlinks),
        "backlinks_median": _median(backlinks),
        "backlinks_max": max(backlinks) if backlinks else None,
        "domain_pop_total": sum(domain_pop),
        "domain_pop_average": _average(domain_pop),
        "domain_pop_median": _median(domain_pop),
        "domain_pop_max": max(domain_pop) if domain_pop else None,
        "oldest_archive_birth_year": min(birth_years) if birth_years else None,
        "newest_archive_birth_year": max(birth_years) if birth_years else None,
        "average_archive_birth_year": _average(birth_years),
        "registered_tlds_total": sum(registered_tlds),
        "related_domains_total": sum(related_domains),
        "top_domains_by_backlinks": top_domains,
        "note": (
            "Computed only from the returned rows of the Expired Domains Scraper run for the supplied listing "
            "URLs and filters; no figure is estimated or invented. Backlinks, Domain Pop, archive birth year "
            "and crawl counts come from the listing table or fallback feed and are omitted when the source "
            "does not report them. Metrics are starting signals, not an availability, trademark or spam check. "
            "Rows from an empty run (status no_results) are excluded."
        ),
    }


# ---- Apify API client ----------------------------------------------------------------------------------------------


class ApifyClient:
    def __init__(
        self,
        token: str | None = None,
        base_url: str | None = None,
        actor: str | None = None,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ):
        self.token = (token if token is not None else os.environ.get("APIFY_TOKEN", "")).strip()
        self.base_url = (base_url or os.environ.get("APIFY_BASE_URL") or DEFAULT_APIFY_BASE).rstrip("/")
        self.actor = actor or os.environ.get("A2A_ACTOR_ID") or DEFAULT_ACTOR
        if timeout is None:
            try:
                timeout = float(os.environ.get("A2A_RUN_TIMEOUT", "240"))
            except ValueError:
                timeout = 240.0
        self.timeout = timeout
        self.poll_interval = poll_interval

    def _request(self, method: str, path: str, payload: dict | None = None) -> dict:
        if not self.token:
            raise ConfigError(
                "APIFY_TOKEN is not set on the server; add it to the environment and restart so the agent can run the Actor."
            )
        query = urlencode({"token": self.token})
        url = f"{self.base_url}{path}?{query}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Accept": "application/json", "User-Agent": "expired-domains-a2a/1.0"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = Request(url, data=data, method=method, headers=headers)
        try:
            with urlopen(request, timeout=30) as response:
                body = response.read()
        except HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            raise ApifyRunError(f"Apify API returned HTTP {exc.code}: {detail or exc.reason}") from None
        except (URLError, TimeoutError, OSError) as exc:
            raise ApifyRunError(f"Apify API request failed: {exc}") from None
        try:
            return json.loads(body.decode("utf-8"))
        except ValueError:
            raise ApifyRunError("Apify API returned a non-JSON response") from None

    def start_run(self, actor_input: dict) -> dict:
        result = self._request("POST", f"/v2/acts/{quote(self.actor, safe='~')}/runs", actor_input)
        data = result.get("data") if isinstance(result, dict) else None
        if not isinstance(data, dict) or not data.get("id"):
            raise ApifyRunError("Apify API did not return a run object")
        return data

    def get_run(self, run_id: str) -> dict:
        result = self._request("GET", f"/v2/actor-runs/{quote(run_id)}")
        return result.get("data") or {}

    def abort_run(self, run_id: str) -> dict:
        result = self._request("POST", f"/v2/actor-runs/{quote(run_id)}/abort")
        return result.get("data") or {}

    def dataset_items(self, dataset_id: str, limit: int = MAX_DATASET_ITEMS) -> list:
        items: list = []
        offset = 0
        page_size = 1000
        while len(items) < limit:
            want = min(page_size, limit - len(items))
            query = urlencode({"token": self.token, "clean": "true", "limit": str(want), "offset": str(offset)})
            url = f"{self.base_url}/v2/datasets/{quote(dataset_id)}/items?{query}"
            request = Request(
                url,
                method="GET",
                headers={"Accept": "application/json", "User-Agent": "expired-domains-a2a/1.0"},
            )
            try:
                with urlopen(request, timeout=60) as response:
                    payload = json.loads(response.read().decode("utf-8"))
            except HTTPError as exc:
                raise ApifyRunError(f"Apify dataset request returned HTTP {exc.code}") from None
            except (URLError, TimeoutError, OSError, ValueError) as exc:
                raise ApifyRunError(f"Apify dataset request failed: {exc}") from None
            if not isinstance(payload, list) or not payload:
                break
            items.extend(payload)
            if len(payload) < want:
                break
            offset += len(payload)
        return items[:limit]

    def run_and_collect(
        self, actor_input: dict, cancel_event: threading.Event | None = None, on_run=None
    ) -> tuple[dict, list]:
        run = self.start_run(actor_input)
        run_id = run["id"]
        if on_run:
            on_run(run)
        deadline = time.time() + self.timeout
        while True:
            if cancel_event is not None and cancel_event.is_set():
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise TaskCanceled(run_id)
            status = run.get("status")
            if status == "SUCCEEDED":
                break
            if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
                detail = str(run.get("statusMessage") or status)
                raise ApifyRunError(f"Actor run {run_id} ended with {status}: {detail}")
            if time.time() > deadline:
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise ApifyRunError(f"Actor run {run_id} did not finish within {int(self.timeout)} seconds")
            time.sleep(self.poll_interval)
            run = self.get_run(run_id)
        dataset_id = run.get("defaultDatasetId")
        if not dataset_id:
            raise ApifyRunError(f"Actor run {run_id} succeeded without a default dataset")
        items = self.dataset_items(dataset_id, limit=MAX_DATASET_ITEMS)
        return run, items


# ---- In-memory task store ------------------------------------------------------------------------------------------


class TaskStore:
    def __init__(self, max_tasks: int = MAX_TASKS):
        self._lock = threading.Lock()
        self._tasks: dict[str, dict] = {}
        self._order: list[str] = []
        self._events: dict[str, threading.Event] = {}
        self._runs: dict[str, str] = {}
        self.max_tasks = max_tasks

    def create(self, context_id: str, message: dict) -> tuple[dict, threading.Event]:
        now = _now()
        task_id = uuid.uuid4().hex
        task = {
            "id": task_id,
            "contextId": context_id,
            "status": {"state": "TASK_STATE_SUBMITTED", "timestamp": now},
            "history": [message],
            "artifacts": [],
        }
        event = threading.Event()
        with self._lock:
            self._tasks[task_id] = task
            self._order.append(task_id)
            self._events[task_id] = event
            while len(self._order) > self.max_tasks:
                old = self._order.pop(0)
                self._tasks.pop(old, None)
                self._events.pop(old, None)
                self._runs.pop(old, None)
        return self._copy(task), event

    def _copy(self, task: dict) -> dict:
        return copy.deepcopy(task)

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            task = self._tasks.get(task_id)
            return self._copy(task) if task else None

    def event(self, task_id: str) -> threading.Event | None:
        with self._lock:
            return self._events.get(task_id)

    def set_run(self, task_id: str, run_id: str) -> None:
        with self._lock:
            self._runs[task_id] = run_id

    def set_state(
        self,
        task_id: str,
        state: str,
        message: dict | None = None,
        artifacts: list | None = None,
        record_history: bool = False,
    ) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return
            if task["status"]["state"] in TERMINAL_STATES:
                return
            task["status"]["state"] = state
            task["status"]["timestamp"] = _now()
            if message is not None:
                task["status"]["message"] = message
                if record_history:
                    task["history"].append(message)
            if artifacts is not None:
                task["artifacts"] = artifacts

    def fail(self, task_id: str, text: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task or task["status"]["state"] in TERMINAL_STATES:
                return
            message = _agent_message(text, task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_FAILED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)

    def cancel(self, task_id: str) -> tuple[dict | None, bool]:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return None, False
            if task["status"]["state"] in TERMINAL_STATES:
                return self._copy(task), False
            event = self._events.get(task_id)
            if event is not None:
                event.set()
            message = _agent_message("Task canceled by the client.", task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_CANCELED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)
            return self._copy(task), True

    def list_tasks(
        self,
        context_id: str | None,
        status: str | None,
        page_size: int,
        offset: int,
        history_length: int | None,
        include_artifacts: bool,
    ) -> dict:
        with self._lock:
            tasks = [copy.deepcopy(t) for t in self._tasks.values()]
        tasks.sort(key=lambda t: t["status"].get("timestamp") or "", reverse=True)
        if context_id:
            tasks = [t for t in tasks if t.get("contextId") == context_id]
        if status:
            tasks = [t for t in tasks if t["status"].get("state") == status]
        total = len(tasks)
        page = tasks[offset : offset + page_size]
        rendered = []
        for task in page:
            if history_length is not None:
                if history_length <= 0:
                    task.pop("history", None)
                else:
                    task["history"] = (task.get("history") or [])[-history_length:]
            if not include_artifacts:
                task.pop("artifacts", None)
            rendered.append(task)
        next_offset = offset + page_size
        token = ""
        if next_offset < total:
            import base64

            token = base64.urlsafe_b64encode(str(next_offset).encode()).decode().rstrip("=")
        return {"tasks": rendered, "nextPageToken": token, "pageSize": page_size, "totalSize": total}


# ---- A2A service ---------------------------------------------------------------------------------------------------


class A2AService:
    def __init__(self, card_template: dict, agents_template: list, client: ApifyClient, store: TaskStore):
        self.card_template = card_template
        self.agents_template = agents_template
        self.client = client
        self.store = store
        self.public_url = ""
        self.bearer_token = ""

    def card_for(self, origin: str) -> dict:
        card = copy.deepcopy(self.card_template)
        interfaces = card.get("supportedInterfaces") or []
        if interfaces:
            interfaces[0]["url"] = origin.rstrip("/") + "/a2a"
        if self.bearer_token:
            card["securitySchemes"] = {
                "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
            }
            card["securityRequirements"] = [{"schemes": {"bearerAuth": {"list": []}}}]
        return card

    def agents_for(self, origin: str) -> list:
        clean = origin.rstrip("/")
        catalog = copy.deepcopy(self.agents_template)
        for agent in catalog:
            agent["url"] = clean + "/a2a"
            if "agent_card_url" in agent:
                agent["agent_card_url"] = clean + "/.well-known/agent-card.json"
            if self.bearer_token:
                agent["authentication"] = {"type": "bearer", "header": "Authorization", "scheme": "Bearer"}
        return catalog

    def execute(self, task_id: str, context_id: str, skill: str, actor_input: dict, event: threading.Event) -> None:
        self.store.set_state(
            task_id,
            "TASK_STATE_WORKING",
            _agent_message(
                "Running Expired Domains Scraper on Apify for the requested listing URLs and filters.",
                task_id,
                context_id,
            ),
        )
        try:
            run, items = self.client.run_and_collect(
                actor_input, cancel_event=event, on_run=lambda r: self.store.set_run(task_id, r.get("id", ""))
            )
        except TaskCanceled:
            return
        except ConfigError as exc:
            self.store.fail(task_id, str(exc))
            return
        except ApifyRunError as exc:
            self.store.fail(task_id, f"The Expired Domains Scraper run failed: {exc}")
            return
        except Exception as exc:  # keep the task machine-readable on unexpected errors
            self.store.fail(task_id, f"Unexpected server error: {exc}")
            return

        if event.is_set():
            return

        marker_note = ""
        for item in items:
            if isinstance(item, dict) and item.get("status") == "no_results":
                marker_note = str(item.get("message") or "").strip()
                break
        rows = _domain_rows(items)
        payload = {
            "skill": skill,
            "input": actor_input,
            "count": len(rows),
            "items": rows,
            "runId": run.get("id"),
            "datasetId": run.get("defaultDatasetId"),
            "source": PRODUCT_URL,
        }
        if not rows:
            note = marker_note or str(run.get("statusMessage") or "").strip()
            if note:
                payload["note"] = note
        if skill == SKILL_SUMMARY:
            summary = summarize_domains(rows)
            payload["summary"] = summary
            text = _summary_text(summary, actor_input)
        else:
            text = _domains_text(len(rows), actor_input)
        artifact = {
            "artifactId": uuid.uuid4().hex,
            "name": "expired-domains" if skill == SKILL_SEARCH else "expired-domains-summary",
            "description": (
                "Expired domain rows returned by the Expired Domains Scraper Apify Actor."
                if skill == SKILL_SEARCH
                else "Deterministic candidate aggregates computed from the returned expired domain rows."
            ),
            "parts": [
                {"data": payload, "mediaType": "application/json"},
                {"text": text, "mediaType": "text/plain"},
            ],
            "metadata": {
                "provider": "benthepythondev",
                "actor": self.client.actor.replace("~", "/"),
                "product_url": PRODUCT_URL,
                "run_id": run.get("id"),
                "dataset_id": run.get("defaultDatasetId"),
            },
        }
        message = _agent_message(text, task_id, context_id)
        self.store.set_state(task_id, "TASK_STATE_COMPLETED", message, artifacts=[artifact], record_history=True)

    def handle_rpc(self, request: dict, headers: dict) -> dict | None:
        if not isinstance(request, dict):
            raise A2AError(-32600, "Request payload validation error", "INVALID_REQUEST")
        rpc_id = request.get("id")
        if request.get("jsonrpc") != "2.0":
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        method = request.get("method")
        if not isinstance(method, str) or not method:
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        params = request.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _rpc_error(rpc_id, -32602, "Invalid parameters", "INVALID_PARAMS")

        version = (headers.get("A2A-Version") or headers.get("a2a-version") or "").strip()
        if version and version not in (A2A_VERSION, A2A_VERSION + ".0", "1"):
            return _rpc_error(
                rpc_id,
                -32009,
                f"Unsupported A2A protocol version: {version}",
                "VERSION_NOT_SUPPORTED",
                {"version": version},
            )

        try:
            result = self.dispatch(method, params)
        except A2AError as exc:
            return _rpc_error(rpc_id, exc.code, exc.message, exc.reason, exc.metadata)
        except Exception as exc:
            return _rpc_error(rpc_id, -32603, "Internal error", "INTERNAL_ERROR", {"detail": str(exc)})

        if "id" not in request:
            return None
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def dispatch(self, method: str, params: dict):
        if method == "SendMessage":
            return self.send_message(params)
        if method == "GetTask":
            return self.get_task(params)
        if method == "ListTasks":
            return self.list_tasks(params)
        if method == "CancelTask":
            return self.cancel_task(params)
        if method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            raise A2AError(
                -32004,
                f"{method} is not supported by this agent (streaming and extended cards are disabled)",
                "UNSUPPORTED_OPERATION",
            )
        if method in (
            "CreateTaskPushNotificationConfig",
            "GetTaskPushNotificationConfig",
            "ListTaskPushNotificationConfigs",
            "DeleteTaskPushNotificationConfig",
        ):
            raise A2AError(-32003, "Push notifications are not supported by this agent", "PUSH_NOTIFICATION_NOT_SUPPORTED")
        raise A2AError(-32601, f"Method not found: {method}", "METHOD_NOT_FOUND")

    def send_message(self, params: dict) -> dict:
        message = params.get("message")
        if not isinstance(message, dict):
            raise InvalidParams("message is required", {"field": "message"})
        message_id = message.get("messageId")
        if not isinstance(message_id, str) or not message_id.strip():
            raise InvalidParams("message.messageId is required", {"field": "message.messageId"})
        role = message.get("role")
        if not isinstance(role, str) or role.lower() not in ("role_user", "user"):
            raise InvalidParams("message.role must be ROLE_USER", {"field": "message.role"})
        parts = message.get("parts")
        if not isinstance(parts, list) or not parts:
            raise InvalidParams("message.parts must be a non-empty array", {"field": "message.parts"})
        for idx, part in enumerate(parts):
            if not isinstance(part, dict) or not any(k in part for k in ("text", "raw", "url", "data")):
                raise InvalidParams(
                    f"message.parts[{idx}] must contain text, raw, url or data",
                    {"field": f"message.parts[{idx}]"},
                )

        skill, raw_input = parse_intent(message)
        actor_input = build_actor_input(raw_input)

        context_id = message.get("contextId") or uuid.uuid4().hex
        user_message = {
            "messageId": message_id,
            "role": "ROLE_USER",
            "contextId": context_id,
            "parts": parts,
        }
        if message.get("taskId"):
            user_message["taskId"] = message["taskId"]
        task, event = self.store.create(context_id, user_message)
        configuration = params.get("configuration") or {}
        if not isinstance(configuration, dict):
            raise InvalidParams("configuration must be an object", {"field": "configuration"})
        return_immediately = bool(configuration.get("returnImmediately"))

        if return_immediately:
            thread = threading.Thread(
                target=self.execute, args=(task["id"], context_id, skill, actor_input, event), daemon=True
            )
            thread.start()
            return {"task": task}

        self.execute(task["id"], context_id, skill, actor_input, event)
        return {"task": self.store.get(task["id"]) or task}

    def get_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task = self.store.get(task_id)
        if not task:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        history_length = params.get("historyLength")
        if history_length is not None:
            if isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0:
                raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
            if history_length == 0:
                task.pop("history", None)
            else:
                task["history"] = (task.get("history") or [])[-history_length:]
        return task

    def list_tasks(self, params: dict) -> dict:
        context_id = params.get("contextId")
        if context_id is not None and not isinstance(context_id, str):
            raise InvalidParams("contextId must be a string", {"field": "contextId"})
        status = params.get("status")
        if status is not None and (not isinstance(status, str) or status not in TASK_STATES):
            raise InvalidParams("status must be a valid TaskState name", {"field": "status"})
        page_size = params.get("pageSize", 20)
        if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1 or page_size > 100:
            raise InvalidParams("pageSize must be an integer from 1 to 100", {"field": "pageSize"})
        page_token = params.get("pageToken") or ""
        offset = 0
        if page_token:
            try:
                import base64

                padded = page_token + "=" * (-len(page_token) % 4)
                offset = int(base64.urlsafe_b64decode(padded.encode()).decode())
            except Exception:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"}) from None
            if offset < 0:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"})
        history_length = params.get("historyLength")
        if history_length is not None and (
            isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0
        ):
            raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
        include_artifacts = bool(params.get("includeArtifacts", False))
        return self.store.list_tasks(context_id, status, page_size, offset, history_length, include_artifacts)

    def cancel_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task, ok = self.store.cancel(task_id)
        if task is None:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        if not ok:
            raise A2AError(-32002, "Task is not cancelable", "TASK_NOT_CANCELABLE", {"taskId": task_id})
        return task


def _params_text(actor_input: dict) -> str:
    parts: list[str] = []
    parts.append("urls: " + ", ".join(actor_input.get("urls") or []))
    parts.append(f"maxResults: {actor_input.get('maxResults')}")
    if actor_input.get("tlds"):
        parts.append("tlds: " + ", ".join(actor_input["tlds"]))
    if actor_input.get("minBacklinks") is not None:
        parts.append(f"minBacklinks: {actor_input['minBacklinks']}")
    if actor_input.get("minDomainAgeYears") is not None:
        parts.append(f"minDomainAgeYears: {actor_input['minDomainAgeYears']}")
    if actor_input.get("maxLength") is not None:
        parts.append(f"maxLength: {actor_input['maxLength']}")
    if actor_input.get("excludeHyphens"):
        parts.append("excludeHyphens: true")
    if actor_input.get("excludeNumbers"):
        parts.append("excludeNumbers: true")
    if actor_input.get("maxPages") is not None:
        parts.append(f"maxPages: {actor_input['maxPages']}")
    return "; ".join(parts)


def _domains_text(count: int, actor_input: dict) -> str:
    if count == 0:
        return (
            f"Expired Domains Scraper returned no domain rows for {_params_text(actor_input)}. "
            "The listing may have no domains matching these filters, or the source returned no usable rows. "
            f"Widen the filters or try another listing URL. Actor page: {PRODUCT_URL}"
        )
    return (
        f"Expired Domains Scraper returned {count} expired domain row(s) for {_params_text(actor_input)}. "
        f"Rows are in the task artifact as JSON. Actor page: {PRODUCT_URL}"
    )


def _summary_text(summary: dict, actor_input: dict) -> str:
    if not summary.get("domain_count"):
        return (
            f"No expired domain rows were returned for {_params_text(actor_input)}, so there is nothing to "
            "summarize. The listing may have no domains matching these filters, or the source returned no "
            f"usable rows. Actor page: {PRODUCT_URL}"
        )
    parts = [
        f"Summary of {summary['domain_count']} expired domain row(s) ({summary['unique_domain_count']} unique "
        f"domain(s)) for {_params_text(actor_input)}."
    ]
    if summary["with_backlinks_count"]:
        parts.append(
            f"Backlinks: average {summary['backlinks_average']}, median {summary['backlinks_median']}, "
            f"max {summary['backlinks_max']} across {summary['with_backlinks_count']} row(s) with backlink data "
            f"(total {summary['backlinks_total']})."
        )
    else:
        parts.append("No returned row included a backlink count.")
    if summary["oldest_archive_birth_year"] is not None:
        parts.append(
            f"Archive birth years: {summary['oldest_archive_birth_year']} to {summary['newest_archive_birth_year']} "
            f"across {summary['with_archive_birth_year_count']} row(s)."
        )
    tlds = summary.get("by_tld") or {}
    if tlds:
        parts.append("By TLD: " + ", ".join(f"{name} ({count})" for name, count in tlds.items()) + ".")
    whois = summary.get("by_whois_status") or {}
    if whois:
        parts.append(
            "By WHOIS status: " + ", ".join(f"{name} ({count})" for name, count in whois.items()) + "."
        )
    sources = summary.get("by_source") or {}
    if sources:
        parts.append("By source: " + ", ".join(f"{name} ({count})" for name, count in sources.items()) + ".")
    top = summary.get("top_domains_by_backlinks") or []
    if top:
        parts.append(
            "Top domains by backlinks: "
            + ", ".join(f"{item['domain']} ({item['backlinks']})" for item in top[:5])
            + "."
        )
    parts.append("Counts are returned rows and metrics are starting signals, not a quality or availability check.")
    parts.append(f"Actor page: {PRODUCT_URL}")
    return " ".join(parts)


# ---- HTTP layer ----------------------------------------------------------------------------------------------------


class A2AHandler(BaseHTTPRequestHandler):
    server_version = "ExpiredDomainsA2AServer/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # never log request paths that could carry tokens
        status = args[1] if len(args) > 1 else ""
        sys.stderr.write(f"[expired-domains-a2a] {self.command} {status}\n")

    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, A2A-Version, A2A-Extensions")

    def _send_json(self, status: int, payload, extra_headers: dict | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _origin(self) -> str:
        public = (self.server.a2a.public_url or "").strip() if hasattr(self.server, "a2a") else ""
        if public:
            return public.rstrip("/")
        host = self.headers.get("Host") or "127.0.0.1"
        proto = self.headers.get("X-Forwarded-Proto") or (
            "http" if host.startswith(("127.0.0.1", "localhost", "[::1]")) else "https"
        )
        return f"{proto}://{host}"

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self._cors()
        self.end_headers()

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlparse(self.path).path
        service: A2AService = self.server.a2a
        if path in ("/.well-known/agent-card.json", "/agent-card.json"):
            card = service.card_for(self._origin())
            body = json.dumps(card, ensure_ascii=False, sort_keys=True).encode("utf-8")
            etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "public, max-age=3600")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, card, {"Cache-Control": "public, max-age=3600", "ETag": etag})
            return
        if path in ("/.well-known/agents.json", "/agents.json"):
            catalog = service.agents_for(self._origin())
            self._send_json(200, catalog, {"Cache-Control": "public, max-age=3600"})
            return
        if path == "/health":
            self._send_json(200, {"status": "healthy", "service": "expired-domains-a2a", "a2a_version": A2A_VERSION})
            return
        if path in ("/", ""):
            origin = self._origin()
            self._send_json(
                200,
                {
                    "name": "Expired Domains Scraper A2A agent",
                    "protocol": "A2A 1.0 (JSON-RPC 2.0 binding)",
                    "agent_card": origin + "/.well-known/agent-card.json",
                    "agents_catalog": origin + "/.well-known/agents.json",
                    "rpc_endpoint": origin + "/a2a",
                    "product_url": PRODUCT_URL,
                },
            )
            return
        if path == "/a2a":
            self._send_json(405, {"error": "method_not_allowed", "detail": "POST JSON-RPC 2.0 to /a2a"})
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path not in ("/a2a", "/"):
            self._send_json(404, {"error": "not_found"})
            return
        service: A2AService = self.server.a2a
        token = service.bearer_token
        if token:
            header = self.headers.get("Authorization") or ""
            expected = "Bearer " + token
            if not hmac.compare_digest(header.encode(), expected.encode()):
                self._send_json(
                    401, {"error": "unauthorized", "detail": "Bearer token required"}, {"WWW-Authenticate": "Bearer"}
                )
                return
        length_header = self.headers.get("Content-Length") or "0"
        try:
            length = int(length_header)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_json(413 if length > MAX_BODY_BYTES else 400, {"error": "invalid_body"})
            return
        raw = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            self._send_json(200, _rpc_error(None, -32700, "Invalid JSON payload", "JSON_PARSE_ERROR"))
            return
        headers = {k: v for k, v in self.headers.items()}
        if isinstance(payload, list):
            if not payload:
                self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
                return
            responses = []
            for item in payload:
                try:
                    response = service.handle_rpc(item, headers)
                except A2AError as exc:
                    response = _rpc_error(
                        item.get("id") if isinstance(item, dict) else None, exc.code, exc.message, exc.reason, exc.metadata
                    )
                if response is not None:
                    responses.append(response)
            if not responses:
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, responses)
            return
        if not isinstance(payload, dict):
            self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
            return
        response = service.handle_rpc(payload, headers)
        if response is None:
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self._cors()
            self.end_headers()
            return
        self._send_json(200, response)


class A2AServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: A2AService, public_url: str = ""):
        self.a2a = service
        self.a2a.public_url = public_url
        super().__init__(address, A2AHandler)


def load_json(path: pathlib.Path):
    return json.loads(path.read_text(encoding="utf-8"))


def create_server(
    host: str = "127.0.0.1",
    port: int = 8787,
    *,
    client: ApifyClient | None = None,
    store: TaskStore | None = None,
    card: dict | None = None,
    agents: list | None = None,
    public_url: str | None = None,
    bearer_token: str | None = None,
) -> A2AServer:
    card_template = card if card is not None else load_json(CARD_PATH)
    agents_template = agents if agents is not None else load_json(AGENTS_PATH)
    service = A2AService(
        card_template,
        agents_template,
        client or ApifyClient(),
        store or TaskStore(),
    )
    service.bearer_token = (bearer_token if bearer_token is not None else os.environ.get("A2A_BEARER_TOKEN", "")).strip()
    resolved_public = public_url if public_url is not None else os.environ.get("A2A_PUBLIC_URL", "")
    return A2AServer((host, port), service, public_url=resolved_public)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A2A v1.0 server for the Expired Domains Scraper Apify Actor")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--actor", default=None, help="Apify Actor id (default benthepythondev~expired-domains-scraper)")
    parser.add_argument("--apify-base", default=None, help="Apify API base URL (default https://api.apify.com)")
    parser.add_argument("--max-run-timeout", type=float, default=None, help="seconds to wait for one Actor run")
    args = parser.parse_args(argv)

    client = ApifyClient(actor=args.actor, base_url=args.apify_base, timeout=args.max_run_timeout)
    httpd = create_server(args.host, args.port, client=client)
    print(f"Expired Domains Scraper A2A server on http://{args.host}:{args.port}")
    print(f"Agent Card: http://{args.host}:{args.port}/.well-known/agent-card.json")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
