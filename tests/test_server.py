import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

PRODUCT_URL = "https://apify.com/benthepythondev/expired-domains-scraper"
FAILURE_URL = "https://www.expireddomains.net/deleted-failure-domains/"
EMPTY_URL = "https://www.expireddomains.net/deleted-empty-domains/"
SLOW_URL = "https://www.expireddomains.net/deleted-slow-domains/"

FIXTURE_ROWS = [
    {
        "domain": "fertehnika.com",
        "domain_tld": "com",
        "backlinks": 1569,
        "domain_pop": 1368,
        "archive_birth_year": 2024,
        "archive_crawl_results": 1538,
        "dmoz": None,
        "registered_tlds": 1,
        "related_domains": 1,
        "dropped": "Ends 2026-12-21 16:00:00 UTC",
        "whois_status": "Closeout ($5)",
        "tld_status": {".com": None},
        "source": "public-feed",
    },
    {
        "domain": "neloreancora.com",
        "domain_tld": "com",
        "backlinks": 428,
        "domain_pop": 319,
        "archive_birth_year": 2009,
        "archive_crawl_results": 398,
        "dmoz": "Top/Arts",
        "registered_tlds": 2,
        "related_domains": 2,
        "dropped": "Ends 2026-12-21 16:00:00 UTC",
        "whois_status": "Closeout ($30)",
        "tld_status": {".com": None},
        "source": "public-feed",
    },
    {
        "domain": "oldsite.org",
        "domain_tld": "org",
        "backlinks": None,
        "domain_pop": None,
        "archive_birth_year": None,
        "archive_crawl_results": None,
        "dmoz": None,
        "registered_tlds": None,
        "related_domains": None,
        "dropped": "Dropped 2026-12-20",
        "whois_status": "Dropped",
        "tld_status": {".org": None},
        "source": "public-feed",
    },
    {
        "domain": "anotherdomain.io",
        "domain_tld": "io",
        "backlinks": 120,
        "domain_pop": 90,
        "archive_birth_year": 2015,
        "archive_crawl_results": 100,
        "dmoz": None,
        "registered_tlds": 3,
        "related_domains": 5,
        "dropped": None,
        "whois_status": None,
        "tld_status": {".io": "Available"},
        "source": "public-listing",
    },
]

NO_RESULTS_FIXTURE = [{"status": "no_results", "message": "The run finished and found no results for this input."}]

DEFAULT_INPUT = {
    "urls": ["https://www.expireddomains.net/deleted-domains/"],
    "maxResults": 50,
}


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        urls = [str(url) for url in (body.get("urls") or [])]
        if path == "/v2/acts/benthepythondev~expired-domains-scraper/runs":
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                status = "RUNNING"
                message = "Done. Pushed 4 domain(s)."
                empty = False
                if FAILURE_URL in urls:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif EMPTY_URL in urls:
                    status = "SUCCEEDED"
                    message = "Done. Pushed 0 domain(s)."
                    empty = True
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": SLOW_URL in urls,
                    "empty": empty,
                }
                self.server.runs[run_id] = run
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = {
                    "id": run["id"],
                    "status": run["status"],
                    "defaultDatasetId": run["defaultDatasetId"],
                    "statusMessage": run["statusMessage"],
                }
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                empty = any(
                    run.get("defaultDatasetId") == dataset_id and run.get("empty") for run in self.server.runs.values()
                )
            return self._send(200, NO_RESULTS_FIXTURE if empty else FIXTURE_ROWS)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~expired-domains-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["supportedInterfaces"][0]["url"], self.base + "/a2a")
        self.assertEqual(card["skills"], committed["skills"])
        self.assertEqual(card["provider"], committed["provider"])
        self.assertEqual(card["capabilities"], committed["capabilities"])
        self.assertEqual(card["documentationUrl"], PRODUCT_URL)
        self.assertEqual(
            card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"}
        )
        self.assertEqual(len(card["skills"]), 2)
        self.assertEqual(
            {s["id"] for s in card["skills"]},
            {"expireddomains.search_domains", "expireddomains.domain_summary"},
        )
        etag = headers["ETag"]
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_configured_public_url(self):
        card = self.httpd.a2a.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = self.httpd.a2a.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")

    def test_agents_catalog_is_valid_array(self):
        status, _, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        catalog = json.loads(body)
        self.assertIsInstance(catalog, list)
        self.assertEqual(len(catalog), 1)
        agent = catalog[0]
        for key in ("name", "description", "url", "version", "capabilities", "authentication"):
            self.assertIn(key, agent)
        self.assertEqual(agent["url"], self.base + "/a2a")
        self.assertEqual([c["name"] for c in agent["capabilities"]], ["search_domains", "domain_summary"])
        for cap in agent["capabilities"]:
            self.assertEqual(cap["input_schema"]["type"], "object")
            props = cap["input_schema"]["properties"]
            self.assertEqual(props["urls"]["type"], "array")
            self.assertEqual(props["urls"]["maxItems"], generate_card.MAX_URLS)
            self.assertEqual(props["urls"]["default"], [generate_card.DEFAULT_LISTING_URL])
            self.assertEqual(props["maxResults"]["type"], "integer")
            self.assertEqual(props["maxResults"]["minimum"], 1)
            self.assertEqual(props["maxResults"]["maximum"], generate_card.MAX_RESULTS)
            self.assertEqual(props["maxResults"]["default"], generate_card.DEFAULT_MAX_RESULTS)
            self.assertEqual(props["tlds"]["maxItems"], generate_card.MAX_TLDS)
            self.assertEqual(props["minBacklinks"]["minimum"], generate_card.MIN_BACKLINKS)
            self.assertEqual(props["minBacklinks"]["maximum"], generate_card.MAX_BACKLINKS)
            self.assertEqual(props["minDomainAgeYears"]["minimum"], generate_card.MIN_AGE_YEARS)
            self.assertEqual(props["minDomainAgeYears"]["maximum"], generate_card.MAX_AGE_YEARS)
            self.assertEqual(props["maxLength"]["minimum"], generate_card.MIN_LENGTH)
            self.assertEqual(props["maxLength"]["maximum"], generate_card.MAX_LENGTH)
            self.assertEqual(props["excludeHyphens"]["type"], "boolean")
            self.assertEqual(props["excludeNumbers"]["type"], "boolean")
            self.assertEqual(props["maxPages"]["minimum"], generate_card.MIN_PAGES)
            self.assertEqual(props["maxPages"]["maximum"], generate_card.MAX_PAGES)
            self.assertEqual(cap["input_schema"]["required"], [])
            self.assertFalse(cap["input_schema"]["additionalProperties"])

    def test_health_index_aliases_and_404(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["product_url"], PRODUCT_URL)
        status, _, _ = request(self.base + "/agent-card.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/agents.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/does-not-exist")
        self.assertEqual(status, 404)
        status, _, _ = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        status, _, _ = request(self.base + "/", "OPTIONS")
        self.assertEqual(status, 204)

    def test_committed_files_match_snapshot(self):
        snapshot = json.loads(
            (ROOT / "data" / "expired-domains-scraper-actor.json").read_text(encoding="utf-8")
        )
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        base = card["supportedInterfaces"][0]["url"][: -len("/a2a")]
        self.assertEqual(card, generate_card.build_card(snapshot, base))
        self.assertEqual(agents, generate_card.build_agents(snapshot, base))
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["description"], snapshot["description"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["iconUrl"], snapshot["picture_url"])
        self.assertEqual(snapshot["actor"], "benthepythondev/expired-domains-scraper")
        self.assertEqual(snapshot["store_url"], PRODUCT_URL)
        self.assertEqual(snapshot["actor_id"], "kteLNty8AEkRIciAk")
        self.assertEqual(
            snapshot["example_input"],
            {
                "urls": ["https://www.expireddomains.net/deleted-com-domains/"],
                "maxResults": 5,
                "tlds": ["com"],
                "maxLength": 5,
            },
        )
        self.assertEqual(snapshot["pricing"]["model"], "PAY_PER_EVENT")
        self.assertEqual(
            [e["key"] for e in snapshot["pricing"]["events"]],
            ["apify-actor-start", "apify-default-dataset-item"],
        )
        self.assertEqual(snapshot["pricing"]["events"][1]["price_usd_free"], 0.0025)
        self.assertEqual(snapshot["pricing"]["events"][0]["price_usd_free"], 0.00005)

    def test_prose_and_catalog_policy(self):
        snapshot = json.loads(
            (ROOT / "data" / "expired-domains-scraper-actor.json").read_text(encoding="utf-8")
        )
        for name in ("README.md", "llms.txt"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("\u2014", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("github.io", text, name)
        for name in ("agent-card.json", "agents.json"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("github.io", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("\u2014", text.replace(snapshot["title"], ""), name)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn(PRODUCT_URL, readme)
        policy_files = ("README.md", "llms.txt", "agent-card.json", "agents.json")
        for name in policy_files:
            lowered = (ROOT / name).read_text(encoding="utf-8").lower()
            for forbidden in (
                "gumroad.com",
                "rapidapi.com",
                "api.market",
                "mcpize",
                "zyla",
                "apilayer",
                "apihub",
                "listingrail",
                "whop.com",
                "stripe.com",
                "paddle.com",
                "lemonsqueezy",
                "paypal",
            ):
                self.assertNotIn(forbidden, lowered, f"{forbidden} in {name}")

    # ---- JSON-RPC core ---------------------------------------------------------------------------------------------

    def test_send_message_search_completed(self):
        data = {
            "urls": [
                "/deleted-com-domains/",
                "https://www.expireddomains.net/deleted-org-domains/",
            ],
            "maxResults": "25",
            "tlds": [".COM", "net", "com"],
            "minBacklinks": 100,
            "minDomainAgeYears": 5,
            "maxLength": 15,
            "excludeHyphens": True,
            "excludeNumbers": True,
            "maxPages": 3,
        }
        response = self.rpc("SendMessage", {"message": self.message(data=data)})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(len(task["artifacts"]), 1)
        artifact = task["artifacts"][0]
        payload = artifact["parts"][0]["data"]
        self.assertEqual(payload["skill"], "expireddomains.search_domains")
        self.assertEqual(payload["count"], len(FIXTURE_ROWS))
        self.assertEqual(payload["items"], FIXTURE_ROWS)
        self.assertEqual(payload["source"], PRODUCT_URL)
        expected_input = {
            "urls": [
                "https://www.expireddomains.net/deleted-com-domains/",
                "https://www.expireddomains.net/deleted-org-domains/",
            ],
            "maxResults": 25,
            "tlds": ["com", "net"],
            "minBacklinks": 100,
            "minDomainAgeYears": 5,
            "maxLength": 15,
            "excludeHyphens": True,
            "excludeNumbers": True,
            "maxPages": 3,
        }
        self.assertEqual(payload["input"], expected_input)
        self.assertIn(PRODUCT_URL, artifact["parts"][1]["text"])
        self.assertEqual([m["role"] for m in task["history"]], ["ROLE_USER", "ROLE_AGENT"])
        self.assertEqual(task["status"]["message"]["role"], "ROLE_AGENT")
        self.assertEqual(self.last_actor_input(), expected_input)

    def test_send_message_text_intent(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    text=(
                        "Find 50 expired .com domains with at least 100 backlinks from "
                        "https://www.expireddomains.net/deleted-com-domains/, maxLength 15, no hyphens, no digits"
                    )
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "expireddomains.search_domains")
        expected = {
            "urls": ["https://www.expireddomains.net/deleted-com-domains/"],
            "maxResults": 50,
            "tlds": ["com"],
            "minBacklinks": 100,
            "maxLength": 15,
            "excludeHyphens": True,
            "excludeNumbers": True,
        }
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    text="Scrape expired domains from /deleted-domains/, maxResults 25, minDomainAgeYears 5, maxPages 3"
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {
                "urls": ["https://www.expireddomains.net/deleted-domains/"],
                "maxResults": 25,
                "minDomainAgeYears": 5,
                "maxPages": 3,
            },
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Only .org domains, older than 10 years, up to 12 characters")},
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"urls": ["https://www.expireddomains.net/deleted-domains/"], "maxResults": 50, "tlds": ["org"],
             "minDomainAgeYears": 10, "maxLength": 12},
        )

    def test_send_message_default_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "expireddomains.search_domains")
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

        response = self.rpc("SendMessage", {"message": self.message(text="List expired domains")})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

    def test_send_message_summary_skill(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "skill": "expireddomains.domain_summary",
                        "urls": ["https://www.expireddomains.net/deleted-com-domains/"],
                        "minBacklinks": 100,
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["domain_count"], 4)
        self.assertEqual(summary["unique_domain_count"], 4)
        self.assertEqual(summary["tld_count"], 3)
        self.assertEqual(summary["by_tld"], {"com": 2, "io": 1, "org": 1})
        self.assertEqual(summary["by_source"], {"public-feed": 3, "public-listing": 1})
        self.assertEqual(
            summary["by_whois_status"],
            {"Closeout ($30)": 1, "Closeout ($5)": 1, "Dropped": 1},
        )
        self.assertEqual(summary["with_backlinks_count"], 3)
        self.assertEqual(summary["with_domain_pop_count"], 3)
        self.assertEqual(summary["with_archive_birth_year_count"], 3)
        self.assertEqual(summary["with_archive_crawl_results_count"], 3)
        self.assertEqual(summary["with_registered_tlds_count"], 3)
        self.assertEqual(summary["with_related_domains_count"], 3)
        self.assertEqual(summary["with_dropped_count"], 3)
        self.assertEqual(summary["with_tld_status_count"], 4)
        self.assertEqual(summary["dmoz_count"], 1)
        self.assertEqual(summary["backlinks_total"], 2117)
        self.assertEqual(summary["backlinks_average"], 705.7)
        self.assertEqual(summary["backlinks_median"], 428)
        self.assertEqual(summary["backlinks_max"], 1569)
        self.assertEqual(summary["domain_pop_total"], 1777)
        self.assertEqual(summary["domain_pop_average"], 592.3)
        self.assertEqual(summary["domain_pop_median"], 319)
        self.assertEqual(summary["domain_pop_max"], 1368)
        self.assertEqual(summary["oldest_archive_birth_year"], 2009)
        self.assertEqual(summary["newest_archive_birth_year"], 2024)
        self.assertEqual(summary["average_archive_birth_year"], 2016.0)
        self.assertEqual(summary["registered_tlds_total"], 6)
        self.assertEqual(summary["related_domains_total"], 8)
        self.assertEqual(
            [item["domain"] for item in summary["top_domains_by_backlinks"]],
            ["fertehnika.com", "neloreancora.com", "anotherdomain.io"],
        )
        self.assertEqual(summary["top_domains_by_backlinks"][0]["backlinks"], 1569)
        self.assertIn("returned rows", summary["note"])
        self.assertIn("not an availability, trademark or spam check", summary["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Summary of 4 expired domain row(s)", text)
        self.assertIn("average 705.7", text)
        self.assertIn("By TLD: com (2), io (1), org (1)", text)
        self.assertIn("Top domains by backlinks: fertehnika.com (1569)", text)
        self.assertIn(PRODUCT_URL, text)

    def test_send_message_summary_from_text(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Summarize expired .com domains from /deleted-com-domains/")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "expireddomains.domain_summary")
        self.assertEqual(
            self.last_actor_input(),
            {"urls": ["https://www.expireddomains.net/deleted-com-domains/"], "maxResults": 50, "tlds": ["com"]},
        )

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Backlink stats for expired domains from https://www.expireddomains.net/deleted-domains/")},
        )
        self.assertNotIn("error", response)
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "expireddomains.domain_summary")

    def test_accepts_wrapped_input_and_arguments(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"skill": "expireddomains.search_domains", "input": {"maxResults": 7, "minBacklinks": 10}}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {
                "urls": ["https://www.expireddomains.net/deleted-domains/"],
                "maxResults": 7,
                "minBacklinks": 10,
            },
        )

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"arguments": {"urls": ["/deleted-org-domains/"], "maxResults": "25"}}
                )
            },
        )
        self.assertNotIn("error", response)
        self.assertEqual(
            self.last_actor_input(),
            {"urls": ["https://www.expireddomains.net/deleted-org-domains/"], "maxResults": 25},
        )

    def test_invalid_params_errors(self):
        too_many_urls = [f"https://www.expireddomains.net/deleted-domains/?page={idx}" for idx in range(21)]
        cases = [
            {"maxResults": -1},
            {"maxResults": 501},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"urls": ["https://example.com/deleted-domains/"]},
            {"urls": ["ftp://www.expireddomains.net/deleted-domains/"]},
            {"urls": ["https://www.expireddomains.net/"]},
            {"urls": ["https://user:pass@www.expireddomains.net/deleted-domains/"]},
            {"urls": [123]},
            {"urls": too_many_urls},
            {"urls": ["https://www.expireddomains.net/" + "x" * 500]},
            {"tlds": ["com"] * 21},
            {"tlds": ["toolongtldname12"]},
            {"tlds": ["com", 5]},
            {"tlds": 5},
            {"minBacklinks": -1},
            {"minBacklinks": 1_000_001},
            {"minBacklinks": True},
            {"minBacklinks": 3.5},
            {"minBacklinks": "abc"},
            {"minDomainAgeYears": -1},
            {"minDomainAgeYears": 51},
            {"minDomainAgeYears": "abc"},
            {"maxLength": 0},
            {"maxLength": 64},
            {"maxLength": True},
            {"maxLength": "abc"},
            {"maxPages": 0},
            {"maxPages": 21},
            {"maxPages": True},
            {"maxPages": "abc"},
            {"excludeHyphens": "yes"},
            {"excludeHyphens": 1},
            {"excludeNumbers": "yes"},
            {"unknown": 1},
            {"skill": "expireddomains.nope"},
        ]
        for data in cases:
            response = self.rpc("SendMessage", {"message": self.message(data=data)})
            self.assertEqual(response["error"]["code"], -32602, data)
            self.assertEqual(response["error"]["data"][0]["reason"], "INVALID_PARAMS")

    def test_invalid_message_shapes(self):
        response = self.rpc("SendMessage", {})
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc(
            "SendMessage", {"message": {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}
        )
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle-1"
        sent = self.rpc(
            "SendMessage",
            {"message": self.message(data={"maxResults": 3}, context_id=context_id)},
        )
        task = sent["result"]["task"]
        task_id = task["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        self.assertEqual(got["result"]["contextId"], context_id)
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_COMPLETED")
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": False})
        result = listed["result"]
        self.assertEqual(result["totalSize"], 1)
        self.assertEqual(result["tasks"][0]["id"], task_id)
        self.assertNotIn("artifacts", result["tasks"][0])
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_COMPLETED"})
        self.assertEqual(filtered["result"]["totalSize"], 1)
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_FAILED"})
        self.assertEqual(filtered["result"]["totalSize"], 0)

    def test_get_and_cancel_unknown_and_terminal(self):
        missing = self.rpc("GetTask", {"id": "nope"})
        self.assertEqual(missing["error"]["code"], -32001)
        self.assertEqual(missing["error"]["data"][0]["reason"], "TASK_NOT_FOUND")
        cancel_missing = self.rpc("CancelTask", {"id": "nope"})
        self.assertEqual(cancel_missing["error"]["code"], -32001)
        sent = self.rpc("SendMessage", {"message": self.message(data={"maxResults": 3})})
        task_id = sent["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        self.assertEqual(cancel_done["error"]["data"][0]["reason"], "TASK_NOT_CANCELABLE")

    def test_unknown_method_and_unsupported_capabilities(self):
        response = self.rpc("NopeMethod", {})
        self.assertEqual(response["error"]["code"], -32601)
        for method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            response = self.rpc(method, {})
            self.assertEqual(response["error"]["code"], -32004, method)
            self.assertEqual(response["error"]["data"][0]["reason"], "UNSUPPORTED_OPERATION")
        response = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(response["error"]["code"], -32003)

    def test_version_header(self):
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "0.3"})
        self.assertEqual(response["error"]["code"], -32009)
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertNotIn("error", response)

    def test_return_immediately_and_cancel(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"urls": [SLOW_URL], "maxResults": 3}),
                "configuration": {"returnImmediately": True},
            },
        )
        task = response["result"]["task"]
        task_id = task["id"]
        self.assertIn(task["status"]["state"], ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"))
        deadline = time.time() + 3
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.actor_inputs and SLOW_URL in (self.mock.actor_inputs[-1].get("urls") or []):
                    break
            time.sleep(0.01)
        canceled = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 3
        while time.time() < deadline and not self.mock.aborts:
            time.sleep(0.01)
        self.assertTrue(self.mock.aborts)
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_CANCELED")

    def test_return_immediately_completes(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"maxResults": 4}),
                "configuration": {"returnImmediately": True},
            },
        )
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 3
        state = None
        got = None
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state in ("TASK_STATE_COMPLETED", "TASK_STATE_FAILED"):
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        self.assertEqual(got["result"]["artifacts"][0]["parts"][0]["data"]["count"], len(FIXTURE_ROWS))

    def test_actor_failure_becomes_failed_task(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"urls": [FAILURE_URL]})})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("FAILED", task["status"]["message"]["parts"][0]["text"])
        self.assertEqual(task["artifacts"], [])

    def test_empty_actor_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"urls": [EMPTY_URL]})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertTrue(payload["runId"])
        self.assertIn("found no results", payload["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("no domain rows", text)
        self.assertIn(PRODUCT_URL, text)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(data={"skill": "expireddomains.domain_summary", "urls": [EMPTY_URL]})},
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["summary"]["domain_count"], 0)
        self.assertEqual(payload["items"], [])

    def test_json_rpc_protocol_errors(self):
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", {"jsonrpc": "1.0", "id": 1, "method": "ListTasks"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)
        status, _, body = request(self.base + "/a2a", "POST", [])
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 5}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", batch)
        self.assertEqual(status, 200)
        results = json.loads(body)
        self.assertEqual(len(results), 2)
        self.assertIn("result", results[0])
        self.assertEqual(results[1]["error"]["code"], -32001)

    def test_notification_returns_no_content(self):
        status, _, body = request(
            self.base + "/a2a",
            "POST",
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {}},
        )
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")

    def test_task_history_length_and_pagination(self):
        context_id = "ctx-page-1"
        ids = []
        for idx in range(3):
            sent = self.rpc(
                "SendMessage",
                {
                    "message": self.message(
                        data={"maxResults": idx + 1}, context_id=context_id
                    )
                },
            )
            ids.append(sent["result"]["task"]["id"])
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertEqual(page1["result"]["totalSize"], 3)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]}
        )
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 1})
        self.assertEqual(len(got["result"]["history"]), 1)
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 0})
        self.assertNotIn("history", got["result"])


class AuthAndConfigTests(unittest.TestCase):
    def setUp(self):
        self.mock = MockApify(("127.0.0.1", 0))
        self.mock_thread = threading.Thread(target=self.mock.serve_forever, daemon=True)
        self.mock_thread.start()
        self.mock_url = f"http://127.0.0.1:{self.mock.server_address[1]}"
        self.httpds = []

    def tearDown(self):
        for httpd in self.httpds:
            httpd.shutdown()
            httpd.server_close()
        self.mock.shutdown()
        self.mock.server_close()

    def make_server(self, token="test-token", bearer_token=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~expired-domains-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer_token)
        self.httpds.append(httpd)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.make_server(bearer_token="s3cret")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        status, _, _ = request(base + "/a2a", "POST", payload)
        self.assertEqual(status, 401)
        status, _, _ = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _, body = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer s3cret"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED")
        status, _, card_body = request(base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        card = json.loads(card_body)
        self.assertIn("bearerAuth", card["securitySchemes"])
        self.assertEqual(card["securitySchemes"]["bearerAuth"]["httpAuthSecurityScheme"]["scheme"], "Bearer")
        self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        _, base = self.make_server(token="")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("APIFY_TOKEN", task["status"]["message"]["parts"][0]["text"])

    def test_bad_apify_token_is_failed_not_crash(self):
        _, base = self.make_server(token="wrong-token")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"maxResults": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("401", task["status"]["message"]["parts"][0]["text"])


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(server.build_actor_input({}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input(
                {
                    "urls": ["/deleted-com-domains/", "https://www.expireddomains.net/deleted-com-domains/"],
                    "maxResults": "25",
                    "tlds": [".COM", "net", "com"],
                    "minBacklinks": "100",
                    "minDomainAgeYears": 5,
                    "maxLength": 15,
                    "excludeHyphens": True,
                    "excludeNumbers": False,
                    "maxPages": 3,
                }
            ),
            {
                "urls": ["https://www.expireddomains.net/deleted-com-domains/"],
                "maxResults": 25,
                "tlds": ["com", "net"],
                "minBacklinks": 100,
                "minDomainAgeYears": 5,
                "maxLength": 15,
                "excludeHyphens": True,
                "excludeNumbers": False,
                "maxPages": 3,
            },
        )
        self.assertEqual(
            server.build_actor_input(
                {
                    "urls": None,
                    "maxResults": None,
                    "tlds": None,
                    "minBacklinks": None,
                    "minDomainAgeYears": None,
                    "maxLength": None,
                    "excludeHyphens": None,
                    "excludeNumbers": None,
                    "maxPages": None,
                }
            ),
            DEFAULT_INPUT,
        )
        self.assertEqual(server.build_actor_input({"urls": "www.expireddomains.net/deleted-domains/"})["urls"],
                         ["https://www.expireddomains.net/deleted-domains/"])
        self.assertEqual(server.build_actor_input({"urls": []}), DEFAULT_INPUT)
        self.assertEqual(server.build_actor_input({"tlds": "com, io"})["tlds"], ["com", "io"])
        self.assertEqual(server.build_actor_input({"tlds": []}) , DEFAULT_INPUT)
        for bad in (
            {"maxResults": -1},
            {"maxResults": 501},
            {"maxResults": True},
            {"maxResults": 3.5},
            {"maxResults": "abc"},
            {"urls": ["https://example.com/deleted-domains/"]},
            {"urls": ["ftp://www.expireddomains.net/deleted-domains/"]},
            {"urls": ["https://www.expireddomains.net/"]},
            {"urls": ["https://user:pass@www.expireddomains.net/deleted-domains/"]},
            {"urls": [123]},
            {"urls": ["https://www.expireddomains.net/" + "x" * 500]},
            {"urls": ["https://www.expireddomains.net/deleted-domains/"] * 21},
            {"tlds": ["com"] * 21},
            {"tlds": ["toolongtldname12"]},
            {"tlds": ["com", 5]},
            {"tlds": 5},
            {"minBacklinks": -1},
            {"minBacklinks": 1_000_001},
            {"minBacklinks": True},
            {"minBacklinks": 3.5},
            {"minBacklinks": "abc"},
            {"minDomainAgeYears": -1},
            {"minDomainAgeYears": 51},
            {"minDomainAgeYears": "abc"},
            {"maxLength": 0},
            {"maxLength": 64},
            {"maxLength": True},
            {"maxLength": "abc"},
            {"maxPages": 0},
            {"maxPages": 21},
            {"maxPages": True},
            {"maxPages": "abc"},
            {"excludeHyphens": "yes"},
            {"excludeHyphens": 1},
            {"excludeNumbers": "yes"},
            {"unknown": 1},
        ):
            with self.assertRaises(server.InvalidParams):
                server.build_actor_input(bad)

    def test_parse_text_extracts_terms_and_limits(self):
        self.assertEqual(
            server._parse_text(
                "Find 50 expired .com domains with at least 100 backlinks from "
                "https://www.expireddomains.net/deleted-com-domains/, maxLength 15, no hyphens, no digits"
            ),
            {
                "urls": ["https://www.expireddomains.net/deleted-com-domains/"],
                "maxResults": 50,
                "tlds": ["com"],
                "minBacklinks": 100,
                "maxLength": 15,
                "excludeHyphens": True,
                "excludeNumbers": True,
            },
        )
        self.assertEqual(
            server._parse_text(
                "Scrape expired domains from /deleted-domains/, maxResults 25, minDomainAgeYears 5, maxPages 3"
            ),
            {
                "urls": ["https://www.expireddomains.net/deleted-domains/"],
                "maxResults": 25,
                "minDomainAgeYears": 5,
                "maxPages": 3,
            },
        )
        self.assertEqual(
            server._parse_text("Only .org domains, older than 10 years, up to 12 characters"),
            {"tlds": ["org"], "minDomainAgeYears": 10, "maxLength": 12},
        )
        self.assertEqual(
            server._parse_text("Get deleted domains with tlds: com, net and minBacklinks 250"),
            {"tlds": ["com", "net"], "minBacklinks": 250},
        )
        self.assertEqual(
            server._parse_text("Fetch expired domains from www.expireddomains.net/deleted-com-domains/"),
            {"urls": ["https://www.expireddomains.net/deleted-com-domains/"]},
        )
        self.assertEqual(server._parse_text("List expired domains"), {})

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize expired domains"))
        self.assertTrue(server._wants_summary("Backlink stats for expired domains"))
        self.assertTrue(server._wants_summary("What is the TLD breakdown?"))
        self.assertTrue(server._wants_summary("How many domains came back?"))
        self.assertFalse(server._wants_summary("Find expired .com domains"))
        self.assertFalse(server._wants_summary("Scrape deleted domains with 100 backlinks"))

    def test_summarize_domains_handles_empty_and_malformed_rows(self):
        summary = server.summarize_domains([{"status": "no_results", "message": "no rows"}])
        self.assertEqual(summary["domain_count"], 0)
        self.assertEqual(summary["unique_domain_count"], 0)
        self.assertEqual(summary["tld_count"], 0)
        self.assertEqual(summary["by_tld"], {})
        self.assertEqual(summary["by_source"], {})
        self.assertEqual(summary["by_whois_status"], {})
        self.assertEqual(summary["with_backlinks_count"], 0)
        self.assertIsNone(summary["backlinks_average"])
        self.assertIsNone(summary["backlinks_median"])
        self.assertIsNone(summary["backlinks_max"])
        self.assertEqual(summary["backlinks_total"], 0)
        self.assertIsNone(summary["oldest_archive_birth_year"])
        self.assertIsNone(summary["newest_archive_birth_year"])
        self.assertIsNone(summary["average_archive_birth_year"])
        self.assertEqual(summary["top_domains_by_backlinks"], [])

        summary = server.summarize_domains(
            [
                "not a row",
                {"status": "no_results", "message": "x"},
                {
                    "domain": "A.com",
                    "domain_tld": " com ",
                    "backlinks": 10,
                    "domain_pop": "5",
                    "archive_birth_year": 2010,
                    "source": "public-listing",
                    "whois_status": "Closeout ($5)",
                    "tld_status": {".com": None},
                },
                {
                    "domain": "b.com",
                    "backlinks": None,
                    "archive_birth_year": "2015",
                    "source": " public-feed ",
                    "dropped": "Dropped 2026-12-21",
                },
                {"domain": "a.com", "backlinks": 30, "domain_pop": 15, "archive_birth_year": 2020},
            ]
        )
        self.assertEqual(summary["domain_count"], 3)
        self.assertEqual(summary["unique_domain_count"], 2)
        self.assertEqual(summary["tld_count"], 1)
        self.assertEqual(summary["by_tld"], {"com": 3})
        self.assertEqual(summary["by_source"], {"public-listing": 1, "public-feed": 1, "unknown": 1})
        self.assertEqual(summary["by_whois_status"], {"Closeout ($5)": 1})
        self.assertEqual(summary["with_backlinks_count"], 2)
        self.assertEqual(summary["with_domain_pop_count"], 2)
        self.assertEqual(summary["with_archive_birth_year_count"], 3)
        self.assertEqual(summary["with_dropped_count"], 1)
        self.assertEqual(summary["with_tld_status_count"], 1)
        self.assertEqual(summary["backlinks_total"], 40)
        self.assertEqual(summary["backlinks_average"], 20.0)
        self.assertEqual(summary["backlinks_median"], 20.0)
        self.assertEqual(summary["backlinks_max"], 30)
        self.assertEqual(summary["domain_pop_total"], 20)
        self.assertEqual(summary["domain_pop_average"], 10.0)
        self.assertEqual(summary["domain_pop_median"], 10.0)
        self.assertEqual(summary["domain_pop_max"], 15)
        self.assertEqual(summary["oldest_archive_birth_year"], 2010)
        self.assertEqual(summary["newest_archive_birth_year"], 2020)
        self.assertEqual(summary["average_archive_birth_year"], 2015.0)
        self.assertEqual(len(summary["top_domains_by_backlinks"]), 1)
        self.assertEqual([item["backlinks"] for item in summary["top_domains_by_backlinks"]], [30])

    def test_domain_rows_drops_markers_and_empty_rows(self):
        rows = server._domain_rows(
            [
                {"status": "no_results", "message": "x"},
                "bad",
                {"domain": "a.com"},
                {"domain": "  "},
                {"domain": "nodot"},
                {"domain": " b.org ", "backlinks": 5},
            ]
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual([row["domain"] for row in rows], ["a.com", " b.org "])

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "REST"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertTrue(any("protocolBinding" in e for e in errors))
        self.assertTrue(any("skills" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
