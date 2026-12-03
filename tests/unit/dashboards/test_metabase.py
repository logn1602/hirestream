"""The Metabase bootstrap (SPEC §14, ADR-0036) against an in-memory Metabase that answers the
REST calls the bootstrap makes, as the pinned v0.63 does: setup, session, database,
collection, card and dashboard, with ids it assigns."""

from __future__ import annotations

import json
import threading
import uuid
from collections.abc import Iterator, Mapping
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from hirestream.cli import app
from hirestream.dashboards import metabase, questions
from hirestream.dashboards.metabase import MetabaseError, Settings
from tests.cli import cli_runner, plain

BASE = "http://mb.test"
EMAIL, PASSWORD = "admin@hirestream.example", "s3cret-admin-1"
ENV = {
    "METABASE_URL": BASE,
    "METABASE_ADMIN_EMAIL": EMAIL,
    "METABASE_ADMIN_PASSWORD": PASSWORD,
    "WAREHOUSE_DB_NAME": "warehouse",
    "WAREHOUSE_DB_USER": "warehouse",
    "WAREHOUSE_DB_PASSWORD": "wh-password-1",
}


class FakeMetabase:
    def __init__(self, *, user: bool = False) -> None:
        self.user = {EMAIL: PASSWORD} if user else {}
        self.sessions: set[str] = set()
        self.ids = iter(range(100, 10_000))
        self.databases: dict[int, dict[str, Any]] = {1: {"id": 1, "name": "Sample Database"}}
        self.collections: dict[int, dict[str, Any]] = {
            9: {"id": 9, "name": "Shubh's Personal Collection"}
        }
        self.cards: dict[int, dict[str, Any]] = {}
        self.dashboards: dict[int, dict[str, Any]] = {}
        self.settings: dict[str, Any] = {}
        self.calls: list[tuple[str, str]] = []

    def new_id(self) -> int:
        return next(self.ids)

    def __call__(
        self, method: str, url: str, body: Any, headers: Mapping[str, str]
    ) -> tuple[int, Any]:
        assert url.startswith(BASE)
        path = url[len(BASE) :]
        self.calls.append((method, path))
        if (method, path) == ("GET", "/api/session/properties"):
            props: dict[str, Any] = {"has-user-setup": bool(self.user)}
            if not self.user:
                props["setup-token"] = "token-1"
            return 200, props
        if (method, path) == ("POST", "/api/setup"):
            assert body["token"] == "token-1" and not self.user
            self.user[body["user"]["email"]] = body["user"]["password"]
            return 200, {"id": "setup-session"}
        if (method, path) == ("POST", "/api/session"):
            if self.user.get(body["username"]) != body["password"]:
                return 401, {"errors": {"password": "did not match stored password"}}
            token = str(uuid.uuid4())
            self.sessions.add(token)
            return 200, {"id": token}
        if headers.get("X-Metabase-Session") not in self.sessions:
            return 401, "Unauthenticated"
        return self.route(method, path, body)

    def route(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        parts = path.split("?")[0].strip("/").split("/")[1:]
        kind = parts[0]
        if kind == "database":
            if method == "GET":
                return 200, {"data": list(self.databases.values()), "total": len(self.databases)}
            if method == "POST":
                db = {"id": self.new_id(), **body}
                self.databases[db["id"]] = db
                return 200, db
            self.databases[int(parts[1])].update(body)
            return 200, self.databases[int(parts[1])]
        if kind == "collection":
            if method == "GET":
                return 200, list(self.collections.values())
            coll = {"id": self.new_id(), **body}
            self.collections[coll["id"]] = coll
            return 200, coll
        if kind == "card":
            if method == "GET":
                return 200, [c for c in self.cards.values() if not c.get("archived")]
            if method == "POST":
                card = {"id": self.new_id(), "archived": False, **body}
                self.cards[card["id"]] = card
                return 200, card
            self.cards[int(parts[1])].update(body)
            return 200, self.cards[int(parts[1])]
        if kind == "dashboard":
            return self.dashboard(method, parts[1:], body)
        if kind == "setting":
            self.settings[parts[1]] = body["value"]
            return 204, None
        return 404, f"no route {method} {path}"

    def dashboard(self, method: str, rest: list[str], body: Any) -> tuple[int, Any]:
        if not rest:
            if method == "GET":
                return 200, [
                    {k: v for k, v in d.items() if k != "dashcards"}
                    for d in self.dashboards.values()
                    if not d.get("archived")
                ]
            dash = {"id": self.new_id(), "archived": False, "dashcards": [], **body}
            self.dashboards[dash["id"]] = dash
            return 200, dash
        dash = self.dashboards[int(rest[0])]
        if rest[1:] == ["public_link"]:
            dash.setdefault("public_uuid", str(uuid.uuid4()))
            return 200, {"uuid": dash["public_uuid"]}
        if method == "GET":
            return 200, dash
        if "dashcards" in body:
            known = {dc["id"] for dc in dash["dashcards"]}
            kept = []
            for dc in body["dashcards"]:
                assert dc["id"] < 0 or dc["id"] in known, dc
                kept.append({**dc, "id": self.new_id() if dc["id"] < 0 else dc["id"]})
            dash["dashcards"] = kept
        dash.update({k: v for k, v in body.items() if k != "dashcards"})
        return 200, dash

    def ours(self) -> int:
        return int(next(c["id"] for c in self.collections.values() if c["name"] == "HireStream"))


@pytest.fixture
def fake() -> FakeMetabase:
    return FakeMetabase()


def run(fake: FakeMetabase, *, public_links: bool = False) -> metabase.Report:
    return metabase.bootstrap(Settings.from_env(ENV), public_links=public_links, transport=fake)


def test_a_first_run_sets_metabase_up_and_builds_both_dashboards(fake: FakeMetabase) -> None:
    report = run(fake)
    boards = questions.dashboards()
    wanted = [c for d in boards for c in d.cards()]
    assert report.created[:3] == [
        "admin user",
        "database HireStream warehouse",
        "collection HireStream",
    ]
    assert len(report.created) == 3 + len(wanted) + len(boards)
    (db,) = [d for d in fake.databases.values() if d["name"] == "HireStream warehouse"]
    assert db["engine"] == "postgres"
    assert {k: db["details"][k] for k in ("host", "port", "dbname")} == {
        "host": "warehouse-db",
        "port": 5432,
        "dbname": "warehouse",
    }
    cards = {c["name"]: c for c in fake.cards.values()}
    for c in wanted:
        stored = cards[c.name]
        assert stored["collection_id"] == fake.ours()
        assert stored["dataset_query"] == {
            "type": "native",
            "database": db["id"],
            "native": {"query": c.sql},
        }
        assert stored["display"] == c.display
    for d in boards:
        (dash,) = [x for x in fake.dashboards.values() if x["name"] == d.name]
        placed = d.placed()
        assert len(dash["dashcards"]) == len(placed)
        for dc, p in zip(dash["dashcards"], placed, strict=True):
            assert (dc["row"], dc["col"], dc["size_x"], dc["size_y"]) == (
                p.row,
                p.col,
                p.item.width,
                p.item.height,
            )
            if isinstance(p.item, questions.Card):
                assert dc["card_id"] == cards[p.item.name]["id"]
            else:
                assert dc["card_id"] is None
                assert dc["visualization_settings"]["text"] == p.item.markdown
    assert "enable-public-sharing" not in fake.settings
    assert report.public_links == {}


def test_a_second_run_creates_nothing_and_keeps_every_id(fake: FakeMetabase) -> None:
    run(fake)
    before = (
        sorted(fake.cards),
        {d["name"]: [dc["id"] for dc in d["dashcards"]] for d in fake.dashboards.values()},
        sorted(fake.databases),
        sorted(fake.collections),
    )
    first_calls = len(fake.calls)
    again = run(fake)
    assert again.created == [] and again.archived == []
    second = fake.calls[first_calls:]
    assert ("POST", "/api/setup") not in second
    assert not [c for c in second if c[0] == "POST" and c[1] != "/api/session"]
    after = (
        sorted(fake.cards),
        {d["name"]: [dc["id"] for dc in d["dashcards"]] for d in fake.dashboards.values()},
        sorted(fake.databases),
        sorted(fake.collections),
    )
    assert after == before


def test_a_question_or_dashboard_no_longer_defined_is_archived(fake: FakeMetabase) -> None:
    run(fake)
    ours = fake.ours()
    fake.cards[1] = {"id": 1, "name": "M01 renamed away", "collection_id": ours}
    fake.cards[2] = {"id": 2, "name": "Someone else's", "collection_id": 9}
    fake.dashboards[3] = {"id": 3, "name": "Old board", "collection_id": ours, "dashcards": []}
    report = run(fake)
    assert report.archived == ["question M01 renamed away", "dashboard Old board"]
    assert fake.cards[1]["archived"] is True and fake.dashboards[3]["archived"] is True
    assert "archived" not in fake.cards[2]


def test_an_existing_admin_skips_setup() -> None:
    fake = FakeMetabase(user=True)
    report = run(fake)
    assert "admin user" not in report.created
    assert ("POST", "/api/setup") not in fake.calls


def test_a_wrong_password_fails_without_echoing_it() -> None:
    fake = FakeMetabase(user=True)
    fake.user[EMAIL] = "another-password-2"
    with pytest.raises(MetabaseError, match=f"can't sign in as {EMAIL} .*HTTP 401") as err:
        run(fake)
    assert PASSWORD not in str(err.value)
    assert "keeps the admin of its first setup" in str(err.value)


def test_two_objects_with_one_name_are_refused(fake: FakeMetabase) -> None:
    fake.collections[7] = {"id": 7, "name": "HireStream"}
    fake.collections[8] = {"id": 8, "name": "HireStream"}
    with pytest.raises(MetabaseError, match="2 objects named 'HireStream'"):
        run(fake)


def test_public_links_turn_public_sharing_on(fake: FakeMetabase) -> None:
    report = run(fake, public_links=True)
    assert fake.settings["enable-public-sharing"] is True
    assert set(report.public_links) == {"HireStream WBR", "Pipeline Health"}
    assert all(
        link.startswith(f"{BASE}/public/dashboard/") for link in report.public_links.values()
    )


def test_settings_name_every_missing_key() -> None:
    with pytest.raises(MetabaseError, match="METABASE_ADMIN_PASSWORD, WAREHOUSE_DB_PASSWORD"):
        Settings.from_env({k: v for k, v in ENV.items() if "PASSWORD" not in k})


def test_settings_refuse_the_example_password() -> None:
    with pytest.raises(MetabaseError, match="change-me"):
        Settings.from_env({**ENV, "METABASE_ADMIN_PASSWORD": "change-me"})


def test_settings_default_to_the_local_stack_and_hide_passwords() -> None:
    env = {k: v for k, v in ENV.items() if k != "METABASE_URL"}
    s = Settings.from_env({**env, "METABASE_PORT": "3001"})
    assert s.url == "http://127.0.0.1:3001"
    assert (s.db_host, s.db_port) == ("warehouse-db", 5432)
    assert PASSWORD not in repr(s) and "wh-password-1" not in repr(s)


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/api/ok":
            payload = json.dumps({"ok": True, "auth": self.headers.get("X-Metabase-Session")})
            self.send_response(200)
        else:
            payload = "Not found."
            self.send_response(404)
        self.end_headers()
        self.wfile.write(payload.encode())

    def do_POST(self) -> None:
        length = int(self.headers["Content-Length"])
        self.send_response(200)
        self.end_headers()
        self.wfile.write(self.rfile.read(length))

    def log_message(self, *args: Any) -> None:
        pass


@pytest.fixture
def server() -> Iterator[str]:
    httpd = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def test_the_http_transport_sends_json_and_returns_errors_as_text(server: str) -> None:
    client = metabase.Client(server)
    client.session = "tok"
    assert client.call("GET", "/api/ok") == {"ok": True, "auth": "tok"}
    assert client.call("POST", "/api/echo", {"a": 1}) == {"a": 1}
    with pytest.raises(MetabaseError, match=r"GET /api/missing: HTTP 404: Not found\."):
        client.call("GET", "/api/missing")


def test_an_unreachable_metabase_says_where_it_looked() -> None:
    httpd = HTTPServer(("127.0.0.1", 0), _Handler)
    port = httpd.server_address[1]
    httpd.server_close()  # nothing listens there now
    with pytest.raises(MetabaseError, match=f"can't reach Metabase at http://127.0.0.1:{port}"):
        metabase.Client(f"http://127.0.0.1:{port}").call("GET", "/api/health")


def test_the_cli_reports_what_it_did(fake: FakeMetabase, monkeypatch: pytest.MonkeyPatch) -> None:
    real = metabase.bootstrap

    def with_fake(s: Settings, *, public_links: bool = False) -> metabase.Report:
        return real(s, public_links=public_links, transport=fake)

    monkeypatch.setattr(metabase, "bootstrap", with_fake)
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    result = cli_runner().invoke(app, ["dashboards", "bootstrap", "--public-links"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert f"metabase={BASE} created" in out
    assert "created: dashboard HireStream WBR" in out
    assert f"public link: Pipeline Health: {BASE}/public/dashboard/" in out
    assert PASSWORD not in out


def test_the_cli_fails_without_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    for k in ENV:
        monkeypatch.delenv(k, raising=False)
    result = cli_runner().invoke(app, ["dashboards", "bootstrap"])
    assert result.exit_code == 1
    assert "dashboards bootstrap: set METABASE_ADMIN_EMAIL" in plain(result.output)
