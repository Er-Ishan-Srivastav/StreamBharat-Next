#!/usr/bin/env python3
"""Idempotently provision Metabase, its warehouse connection, questions and dashboards."""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path


BASE_URL = os.getenv("METABASE_URL", "http://localhost:3000").rstrip("/")
ADMIN_EMAIL = os.getenv("METABASE_ADMIN_EMAIL", "admin@streambharat.local")
ADMIN_PASSWORD = os.getenv("METABASE_ADMIN_PASSWORD", "StreamBharat2026!")
WAREHOUSE_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ott_local_dev")
WAREHOUSE_HOST = os.getenv("POSTGRES_HOST", "postgres")
QUESTIONS_FILE = Path("config/dashboard/streambharat-metabase-questions.md")
COLLECTION_NAME = "StreamBharat Operations & Business Intelligence"


class MetabaseAPI:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.session_id = None

    def request(self, method: str, path: str, payload=None, authenticated=True):
        headers = {"Accept": "application/json"}
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode("utf-8")
        if authenticated and self.session_id:
            headers["X-Metabase-Session"] = self.session_id
        request = urllib.request.Request(
            self.base_url + path, data=body, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=45) as response:
                raw = response.read()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Metabase API {method} {path} returned HTTP {exc.code}: {detail[:1200]}"
            ) from exc

    def wait_until_ready(self, timeout_seconds=240):
        deadline = time.monotonic() + timeout_seconds
        last_error = None
        while time.monotonic() < deadline:
            try:
                result = self.request("GET", "/api/health", authenticated=False)
                if result.get("status") == "ok":
                    return
            except Exception as exc:
                last_error = exc
            time.sleep(3)
        raise RuntimeError(f"Metabase did not become healthy: {last_error}")

    def authenticate(self):
        properties = self.request(
            "GET", "/api/session/properties", authenticated=False
        )
        if properties.get("setup-token"):
            result = self.request(
                "POST",
                "/api/setup",
                {
                    "token": properties["setup-token"],
                    "user": {
                        "first_name": "StreamBharat",
                        "last_name": "Admin",
                        "email": ADMIN_EMAIL,
                        "password": ADMIN_PASSWORD,
                    },
                    "prefs": {
                        "site_name": "StreamBharat",
                        "site_locale": "en",
                    },
                },
                authenticated=False,
            )
            self.session_id = result["id"]
            print("Created the initial Metabase administrator.")
        else:
            result = self.request(
                "POST",
                "/api/session",
                {"username": ADMIN_EMAIL, "password": ADMIN_PASSWORD},
                authenticated=False,
            )
            self.session_id = result["id"]
            print("Authenticated with the existing Metabase administrator.")


def _list_payload(result):
    if isinstance(result, list):
        return result
    if isinstance(result, dict):
        return result.get("data", result.get("items", []))
    return []


def parse_dashboard_spec(path: Path):
    dashboards = []
    dashboard = None
    question = None
    sql_lines = []
    in_sql = False

    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("## Dashboard "):
            title = line.split("—", 1)[-1].strip()
            dashboard = {"name": title, "questions": []}
            dashboards.append(dashboard)
            question = None
        elif dashboard and line.startswith("**") and line.endswith("**"):
            question = line.strip("*").strip()
        elif dashboard and line.strip() == "```sql":
            in_sql = True
            sql_lines = []
        elif in_sql and line.strip() == "```":
            sql = "\n".join(sql_lines).strip()
            if question and sql:
                dashboard["questions"].append({"name": question, "sql": sql})
            in_sql = False
            question = None
        elif in_sql:
            sql_lines.append(line)

    return dashboards


def build_card_payload(question, database_id, collection_id, card_name):
    """Build the saved-question payload used for creates and in-place updates."""
    return {
        "name": card_name,
        "description": f"Managed from {QUESTIONS_FILE.as_posix()}",
        "display": "table",
        "visualization_settings": {},
        "dataset_query": {
            "database": database_id,
            "type": "native",
            "native": {
                "query": question["sql"],
                "template-tags": {},
            },
        },
        "collection_id": collection_id,
        "type": "question",
    }


def default_dashcard_layout(index: int, width: int = 12, height: int = 6):
    """Lay out cards on Metabase's 24-column grid without overflowing."""
    if width < 1 or width > 24:
        raise ValueError("Dashcard width must be between 1 and 24")
    if height < 1:
        raise ValueError("Dashcard height must be positive")
    per_row = max(1, 24 // width)
    return {
        "row": (index // per_row) * height,
        "col": (index % per_row) * width,
        "size_x": width,
        "size_y": height,
    }


def main():
    api = MetabaseAPI(BASE_URL)
    api.wait_until_ready()
    api.authenticate()

    databases = _list_payload(api.request("GET", "/api/database"))
    database = next(
        (item for item in databases if item.get("name") == "StreamBharat Warehouse"),
        None,
    )
    if database is None:
        database = api.request(
            "POST",
            "/api/database",
            {
                "name": "StreamBharat Warehouse",
                "engine": "postgres",
                "details": {
                    "host": WAREHOUSE_HOST,
                    "port": int(os.getenv("POSTGRES_PORT", "5432")),
                    "dbname": os.getenv("POSTGRES_DB", "ottdw"),
                    "user": os.getenv("POSTGRES_USER", "ott"),
                    "password": WAREHOUSE_PASSWORD,
                    "ssl": False,
                },
            },
        )
        print("Connected Metabase to the StreamBharat PostgreSQL warehouse.")
    database_id = database["id"]

    collections = _list_payload(api.request("GET", "/api/collection"))
    collection = next(
        (item for item in collections if item.get("name") == COLLECTION_NAME),
        None,
    )
    if collection is None:
        collection = api.request(
            "POST",
            "/api/collection",
            {
                "name": COLLECTION_NAME,
                "description": "Executive performance, streaming operations, finance and data quality.",
            },
        )
    collection_id = collection["id"]

    cards = _list_payload(api.request("GET", "/api/card"))
    cards_by_name = {item.get("name"): item for item in cards}
    dashboards = parse_dashboard_spec(QUESTIONS_FILE)
    dashboard_index = {
        item.get("name"): item
        for item in _list_payload(api.request("GET", "/api/dashboard"))
    }

    for dashboard_spec in dashboards:
        dashboard_name = dashboard_spec["name"]
        dashboard = dashboard_index.get(dashboard_name)
        if dashboard is None:
            dashboard = api.request(
                "POST",
                "/api/dashboard",
                {
                    "name": dashboard_name,
                    "description": f"StreamBharat {dashboard_name} dashboard.",
                    "collection_id": collection_id,
                    "parameters": [],
                },
            )
            print(f"Created dashboard: {dashboard_name}")
        dashboard_id = dashboard["id"]
        details = api.request("GET", f"/api/dashboard/{dashboard_id}")
        dashcards = list(details.get("dashcards", []))
        dashcards_by_card_id = {
            item.get("card_id"): item
            for item in dashcards
            if item.get("card_id") is not None
        }
        next_dashcards = []

        for index, question in enumerate(dashboard_spec["questions"]):
            card_name = f"{dashboard_name} — {question['name']}"
            card = cards_by_name.get(card_name)
            card_payload = build_card_payload(
                question, database_id, collection_id, card_name
            )
            if card is None:
                card = api.request("POST", "/api/card", card_payload)
                print(f"Created question: {card_name}")
            else:
                # Keep the existing card ID and refresh its native SQL/settings.
                api.request("PUT", f"/api/card/{card['id']}", card_payload)
                print(f"Updated question: {card_name}")
            cards_by_name[card_name] = card

            existing = dashcards_by_card_id.get(card["id"])
            if existing:
                dashcard = {
                    "id": existing["id"],
                    "card_id": card["id"],
                    "row": existing.get("row", 0),
                    "col": existing.get("col", 0),
                    "size_x": existing.get("size_x", 12),
                    "size_y": existing.get("size_y", 6),
                    "parameter_mappings": existing.get("parameter_mappings", []),
                    "visualization_settings": existing.get("visualization_settings", {}),
                    "series": existing.get("series", []),
                }
            else:
                dashcard = {
                    "id": -1 - index,
                    "card_id": card["id"],
                    **default_dashcard_layout(index),
                    "parameter_mappings": [],
                    "visualization_settings": {},
                    "series": [],
                }
            next_dashcards.append(dashcard)

        # Retain unrelated cards already placed on this dashboard.
        managed_ids = {item["card_id"] for item in next_dashcards}
        for existing in dashcards:
            if existing.get("card_id") not in managed_ids:
                next_dashcards.append({
                    "id": existing["id"],
                    "card_id": existing.get("card_id"),
                    "row": existing.get("row", 0),
                    "col": existing.get("col", 0),
                    "size_x": existing.get("size_x", 12),
                    "size_y": existing.get("size_y", 6),
                    "parameter_mappings": existing.get("parameter_mappings", []),
                    "visualization_settings": existing.get("visualization_settings", {}),
                    "series": existing.get("series", []),
                })

        api.request("PUT", f"/api/dashboard/{dashboard_id}", {
            "name": dashboard_name,
            "description": f"StreamBharat {dashboard_name} dashboard.",
            "collection_id": collection_id,
            "parameters": details.get("parameters", []),
            "dashcards": next_dashcards,
        })
        print(
            f"Dashboard ready: {dashboard_name} "
            f"http://localhost:3000/dashboard/{dashboard_id}"
        )

    print("Metabase warehouse connection, collection, saved questions and dashboards are ready.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Metabase bootstrap failed: {exc}", file=sys.stderr)
        sys.exit(1)
