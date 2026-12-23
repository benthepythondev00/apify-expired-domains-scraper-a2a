# Expired Domains Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [Expired Domains Scraper Apify Actor](https://apify.com/benthepythondev/expired-domains-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its two skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns expired domain rows or a deterministic candidate summary.

The Actor scrapes ExpiredDomains.net listing pages and returns one row per expired or deleted domain with backlinks, Domain Pop, archive birth year, archive crawl count, Dmoz status, registered TLD count, related domain count, drop text, WHOIS status and TLD availability. Filters for TLD, minimum backlinks, minimum domain age, maximum name length, hyphens and digits run inside the Actor before a row is saved, so you pay only for matching domains. When the listing is login-walled or matches no filter, the Actor falls back to live public expired-domain feeds. No Login, account or API key on the source site is required.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the Expired Domains agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/expired-domains-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-expired-domains-scraper-a2a.git
cd apify-expired-domains-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at
`http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/expired-domains-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~expired-domains-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-expired-domains-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `expireddomains.search_domains` and `expireddomains.domain_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).
- `iconUrl`: the live Actor icon from the Store snapshot.

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

### `expireddomains.search_domains`

Scrapes ExpiredDomains.net listing pages and returns one structured row per expired domain. The input maps directly to the Apify Actor input:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `urls` | array of strings | `["https://www.expireddomains.net/deleted-domains/"]` | Up to 20 ExpiredDomains.net listing URLs or paths such as `/deleted-com-domains/`. Filtered search pages are supported. Only `expireddomains.net` and `www.expireddomains.net` hosts are accepted; entries are normalized to `https://www.expireddomains.net/...` and duplicates are removed. |
| `maxResults` | integer | `50` | 1 to 500 domains per listing URL. Without filters the Actor reads the first page (25 domains); with filters it reads further pages until this many domains match. |
| `tlds` | array of strings | omitted | Up to 20 TLD endings such as `com`, `net`, `org` or `io`, with or without a leading dot. Omit or pass an empty list to keep every TLD. |
| `minBacklinks` | integer | omitted | 0 to 1000000. Keep only domains with at least this many backlinks (Majestic count from the listing). Domains without a count are dropped. |
| `minDomainAgeYears` | integer | omitted | 0 to 50. Keep only domains whose first-seen year is at least this many years old. Domains without a first-seen year are dropped. |
| `maxLength` | integer | omitted | 1 to 63. Keep only domains whose name without the TLD has at most this many characters. |
| `excludeHyphens` | boolean | omitted | Drop domains with a hyphen in the name. |
| `excludeNumbers` | boolean | omitted | Drop domains with a digit in the name. |
| `maxPages` | integer | omitted | 1 to 20 listing pages of 25 domains to read per URL. When omitted the Actor uses 1 page without filters and 20 pages with filters. |

Only fields present in the request are sent to the Actor. Omitted filters are not sent, so a request with only `urls` and `maxResults` applies no TLD or length filter. To match the Console default form, send `tlds: ["com"]` and `maxLength: 15` explicitly.

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields:

| Field | Type | Description |
| --- | --- | --- |
| `domain` | string | Domain name from the listing or fallback feed. |
| `domain_tld` | string | Top-level domain, lowercased. |
| `backlinks` | integer or null | Majestic backlink count from the listing. |
| `domain_pop` | integer or null | Domain Pop count from the listing (referring domains on fallback rows). |
| `archive_birth_year` | integer or null | First-seen year at the archive, or year minus domain age on fallback rows. |
| `archive_crawl_results` | integer or null | Archive crawl result count (Semrush indexed pages on fallback rows). |
| `dmoz` | string or null | Dmoz field when the listing shows one. |
| `registered_tlds` | integer or null | Number of registered related TLDs (exact-match TLDs on fallback rows). |
| `related_domains` | integer or null | Related domain count (keyword registrations on fallback rows). |
| `dropped` | string or null | Drop text from the listing, such as an auction end time or drop date. |
| `whois_status` | string or null | WHOIS or closeout status text from the listing. |
| `tld_status` | object or null | Map of TLD to availability status; fallback rows report the domain's TLD with `null`. |
| `source` | string | Neutral label: `public-listing` or `public-feed`. |

Notes from the Actor's documented behavior:

- ExpiredDomains.net can show a login wall to guests. The Actor then falls back to live GoDaddy Auctions closeout and WhoisFreaks daily dropped and expired feeds, with the same filters applied. Fallback rows omit metrics those feeds do not report.
- When a run finds no rows, the Actor ends `SUCCEEDED` with one marker row `{"status": "no_results", "message": "..."}`. The server drops that marker row and completes the task with `count: 0`, `items: []` and the run or marker message in `note`.
- A run that ends `FAILED`, `ABORTED` or `TIMED-OUT` produces a failed task carrying the Apify run status message; no rows are invented.
- Rows carry summary metrics only, not individual backlink URLs, anchors or traffic estimates. They do not prove current availability, trademark safety or spam history. Verify those with a registrar and due diligence before buying or rebuilding a domain.

### `expireddomains.domain_summary`

Runs the same expired domain search and computes aggregates from the returned rows only:

- `domain_count`, `unique_domain_count`, `tld_count`
- `by_tld`, `by_source` and `by_whois_status` counts (top 15 each, sorted by count then name)
- `with_backlinks_count`, `with_domain_pop_count`, `with_archive_birth_year_count`, `with_archive_crawl_results_count`, `with_registered_tlds_count`, `with_related_domains_count`, `with_dropped_count`, `with_tld_status_count`, `dmoz_count`
- `backlinks_total`, `backlinks_average`, `backlinks_median`, `backlinks_max`
- `domain_pop_total`, `domain_pop_average`, `domain_pop_median`, `domain_pop_max`
- `oldest_archive_birth_year`, `newest_archive_birth_year`, `average_archive_birth_year`
- `registered_tlds_total`, `related_domains_total`
- `top_domains_by_backlinks`: up to 10 unique domains sorted by backlink count, then domain name, with `domain`, `domain_tld`, `backlinks`, `domain_pop` and `archive_birth_year`
- `note` reminding that counts are returned rows, that metrics are starting signals rather than a quality or availability check, and that empty-run marker rows are excluded

No score, valuation or availability claim is estimated or invented. Rows without a numeric value for a metric are left out of that metric's average, median and max.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"urls": ["https://www.expireddomains.net/deleted-com-domains/"], "maxResults": 50, "tlds": ["com"], "minBacklinks": 100}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Find 50 expired .com domains with at least 100 backlinks from https://www.expireddomains.net/deleted-com-domains/, maxLength 15, no hyphens, no digits` maps to that listing URL, `maxResults=50`, `tlds=["com"]`, `minBacklinks=100`, `maxLength=15` and both exclusions. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "expireddomains.domain_summary"` in the data part, or write a request such as `Summarize expired .com domains from /deleted-com-domains/` or `Backlink stats for expired domains from https://www.expireddomains.net/deleted-domains/`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t expired-domains-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  expired-domains-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/expired-domains-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The Expired Domains Scraper Actor is pay-per-event on Apify. In the committed snapshot of the live Store metadata (Actor version 1.0.29, 567 total runs, 34 users all time, 9 users in the last 30 days), each saved domain is $0.0025 on the Free plan and the Actor Start event is $0.00005 on the Free plan; paid Apify plans receive tiered discounts. Filtered-out domains are not saved and not charged. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/expired-domains-scraper

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by ExpiredDomains.net. The Actor page on apify.com is the authoritative source for pricing and terms. Expired domain listings and fallback feeds contain public domain research data; review each candidate's backlink profile, trademark risk, spam history and availability before buying or rebuilding it.

## License

MIT. See `LICENSE`.
