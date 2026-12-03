"""Bootstrap Metabase over the warehouse (SPEC §14, ADR-0036), through its REST API as of the
pinned image (`docker/docker-compose.yml`, v0.63).

Idempotent: every object is matched by name and updated in place, so a second run creates
nothing. The repository is the source of truth: each run rewrites every question's SQL and
settings, and the HireStream collection belongs to the bootstrap, so a question or dashboard in
it that the repository no longer defines (one renamed, say) is archived to Metabase's trash,
where it can be restored. First-time setup runs only while Metabase has no user. No message
includes a password or the session token."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Final

from hirestream.dashboards import questions

COLLECTION: Final = "HireStream"
DATABASE: Final = "HireStream warehouse"
SITE_NAME: Final = "HireStream"
ENV_URL: Final = "METABASE_URL"
ENV_EMAIL: Final = "METABASE_ADMIN_EMAIL"
ENV_PASSWORD: Final = "METABASE_ADMIN_PASSWORD"


class MetabaseError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    """Where Metabase is, its admin, and the warehouse as Metabase reaches it: inside the
    compose network, warehouse-db on 5432, not the host's port."""

    url: str
    email: str
    password: str = field(repr=False)
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        needed = (ENV_EMAIL, ENV_PASSWORD, "WAREHOUSE_DB_NAME", "WAREHOUSE_DB_USER",
                  "WAREHOUSE_DB_PASSWORD")  # fmt: skip
        missing = [k for k in needed if not env.get(k)]
        if missing:
            raise MetabaseError(
                f"set {', '.join(missing)} in .env and run with `uv run --env-file .env`"
            )
        if env[ENV_PASSWORD] == "change-me":
            raise MetabaseError(f"{ENV_PASSWORD} is still change-me: pick a real password")
        port = env.get("METABASE_PORT", "3000")
        return cls(
            url=env.get(ENV_URL, f"http://127.0.0.1:{port}").rstrip("/"),
            email=env[ENV_EMAIL],
            password=env[ENV_PASSWORD],
            db_host=env.get("METABASE_WAREHOUSE_HOST", "warehouse-db"),
            db_port=int(env.get("METABASE_WAREHOUSE_PORT", "5432")),
            db_name=env["WAREHOUSE_DB_NAME"],
            db_user=env["WAREHOUSE_DB_USER"],
            db_password=env["WAREHOUSE_DB_PASSWORD"],
        )


Transport = Callable[[str, str, Any, Mapping[str, str]], tuple[int, Any]]


def http_transport(method: str, url: str, body: Any, headers: Mapping[str, str]) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers=dict(headers))
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")[:500]
    except urllib.error.URLError as exc:
        raise MetabaseError(
            f"can't reach Metabase at {url.split('/api/')[0]}: {exc.reason}"
        ) from exc


class Client:
    def __init__(self, base: str, transport: Transport = http_transport) -> None:
        self.base = base
        self.transport = transport
        self.session: str | None = None

    def call(self, method: str, path: str, body: Any = None) -> Any:
        headers = {"Content-Type": "application/json"}
        if self.session:
            headers["X-Metabase-Session"] = self.session
        status, out = self.transport(method, self.base + path, body, headers)
        if status >= 300:
            raise MetabaseError(f"{method} {path}: HTTP {status}: {out}")
        return out


@dataclass
class Report:
    created: list[str] = field(default_factory=list)
    updated: list[str] = field(default_factory=list)
    archived: list[str] = field(default_factory=list)
    public_links: dict[str, str] = field(default_factory=dict)


def _by_name(items: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    found = [i for i in items if i.get("name") == name and not i.get("archived")]
    if len(found) > 1:
        raise MetabaseError(f"{len(found)} objects named {name!r}: remove the extras")
    return found[0] if found else None


def setup(client: Client, s: Settings, report: Report) -> None:
    """First-time setup while Metabase has no user, then a session as the admin."""
    props = client.call("GET", "/api/session/properties")
    if not props.get("has-user-setup"):
        client.call(
            "POST",
            "/api/setup",
            {
                "token": props["setup-token"],
                "user": {
                    "email": s.email,
                    "password": s.password,
                    "first_name": "HireStream",
                    "last_name": "Admin",
                    "site_name": SITE_NAME,
                },
                "prefs": {"site_name": SITE_NAME, "allow_tracking": False},
            },
        )
        report.created.append("admin user")
    try:
        login = client.call("POST", "/api/session", {"username": s.email, "password": s.password})
    except MetabaseError as exc:
        raise MetabaseError(
            f"can't sign in as {s.email} ({exc}): Metabase keeps the admin of its first setup, "
            "so use those credentials or reset its volume (RUNBOOK, Dashboards)"
        ) from exc
    client.session = login["id"]


def database(client: Client, s: Settings, report: Report) -> int:
    body = {
        "engine": "postgres",
        "name": DATABASE,
        "details": {
            "host": s.db_host,
            "port": s.db_port,
            "dbname": s.db_name,
            "user": s.db_user,
            "password": s.db_password,
            "ssl": False,
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "metrics,gold,ops",
        },
    }
    listed = client.call("GET", "/api/database")
    found = _by_name(listed["data"] if isinstance(listed, dict) else listed, DATABASE)
    if found is None:
        db_id = int(client.call("POST", "/api/database", body)["id"])
        report.created.append(f"database {DATABASE}")
    else:
        db_id = int(found["id"])
        client.call("PUT", f"/api/database/{db_id}", body)
        report.updated.append(f"database {DATABASE}")
    return db_id


def collection(client: Client, report: Report) -> int:
    found = _by_name(client.call("GET", "/api/collection"), COLLECTION)
    if found is not None:
        return int(found["id"])
    report.created.append(f"collection {COLLECTION}")
    return int(client.call("POST", "/api/collection", {"name": COLLECTION})["id"])


def _in_collection(items: list[dict[str, Any]], coll: int) -> list[dict[str, Any]]:
    return [i for i in items if i.get("collection_id") == coll]


def cards(
    client: Client, db_id: int, coll: int, wanted: list[questions.Card], report: Report
) -> dict[str, int]:
    """Each question created, or updated in place by name in the collection."""
    existing = _in_collection(client.call("GET", "/api/card?f=all"), coll)
    ids: dict[str, int] = {}
    for c in wanted:
        body = {
            "name": c.name,
            "description": c.description or None,
            "collection_id": coll,
            "display": c.display,
            "visualization_settings": c.visualization_settings(),
            "dataset_query": {"type": "native", "database": db_id, "native": {"query": c.sql}},
        }
        found = _by_name(existing, c.name)
        if found is None:
            ids[c.name] = int(client.call("POST", "/api/card", body)["id"])
            report.created.append(f"question {c.name}")
        else:
            ids[c.name] = int(found["id"])
            client.call("PUT", f"/api/card/{ids[c.name]}", body)
            report.updated.append(f"question {c.name}")
    for stale in existing:
        if stale.get("name") not in ids and not stale.get("archived"):
            client.call("PUT", f"/api/card/{stale['id']}", {"archived": True})
            report.archived.append(f"question {stale['name']}")
    return ids


def dashboard(
    client: Client,
    coll: int,
    d: questions.Dashboard,
    card_ids: Mapping[str, int],
    report: Report,
    existing: list[dict[str, Any]],
) -> int:
    """The dashboard by name, its cards laid out as `d.placed()`. Existing dashcards are reused
    by question (and text cards by position), so their ids stay put across runs."""
    found = _by_name(existing, d.name)
    if found is None:
        dash_id = int(
            client.call(
                "POST",
                "/api/dashboard",
                {"name": d.name, "description": d.description, "collection_id": coll},
            )["id"]
        )
        report.created.append(f"dashboard {d.name}")
        current: list[dict[str, Any]] = []
    else:
        dash_id = int(found["id"])
        current = client.call("GET", f"/api/dashboard/{dash_id}").get("dashcards", [])
        report.updated.append(f"dashboard {d.name}")
    by_card = {dc["card_id"]: dc["id"] for dc in current if dc.get("card_id") is not None}
    texts = [dc["id"] for dc in current if dc.get("card_id") is None]
    next_new = -1
    dashcards = []
    for p in d.placed():
        if isinstance(p.item, questions.Card):
            card_id: int | None = card_ids[p.item.name]
            dc_id = by_card.pop(card_id, None)
            settings: dict[str, Any] = {}
        else:
            card_id = None
            dc_id = texts.pop(0) if texts else None
            settings = {
                "virtual_card": {
                    "name": None,
                    "display": "text",
                    "visualization_settings": {},
                    "dataset_query": {},
                    "archived": False,
                },
                "text": p.item.markdown,
            }
        if dc_id is None:
            dc_id, next_new = next_new, next_new - 1
        dashcards.append(
            {
                "id": dc_id,
                "card_id": card_id,
                "row": p.row,
                "col": p.col,
                "size_x": p.item.width,
                "size_y": p.item.height,
                "visualization_settings": settings,
                "parameter_mappings": [],
            }
        )
    client.call(
        "PUT",
        f"/api/dashboard/{dash_id}",
        {"description": d.description, "dashcards": dashcards},
    )
    return dash_id


def public_link(client: Client, dash_id: int) -> str:
    """A public (no login) link to the dashboard, for screenshots of the local instance. Turns
    on public sharing, which is off unless asked for."""
    client.call("PUT", "/api/setting/enable-public-sharing", {"value": True})
    uuid = client.call("POST", f"/api/dashboard/{dash_id}/public_link")["uuid"]
    return f"{client.base}/public/dashboard/{uuid}"


def bootstrap(
    s: Settings, *, public_links: bool = False, transport: Transport = http_transport
) -> Report:
    client = Client(s.url, transport)
    report = Report()
    setup(client, s, report)
    db_id = database(client, s, report)
    coll = collection(client, report)
    boards = questions.dashboards()
    wanted = [c for d in boards for c in d.cards()]
    names = [c.name for c in wanted]
    if len(set(names)) != len(names):
        raise MetabaseError("two questions share a name: names are their identity")
    card_ids = cards(client, db_id, coll, wanted, report)
    existing = [
        b
        for b in _in_collection(client.call("GET", "/api/dashboard/"), coll)
        if not b.get("archived")
    ]
    for d in boards:
        dash_id = dashboard(client, coll, d, card_ids, report, existing)
        if public_links:
            report.public_links[d.name] = public_link(client, dash_id)
    defined = {d.name for d in boards}
    for stale in existing:
        if stale.get("name") not in defined:
            client.call("PUT", f"/api/dashboard/{stale['id']}", {"archived": True})
            report.archived.append(f"dashboard {stale['name']}")
    return report
