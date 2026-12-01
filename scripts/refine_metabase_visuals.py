#!/usr/bin/env python3
"""Apply StreamBharat Metabase visualizations and dashboard layouts."""

import argparse
import sys

from bootstrap_metabase import (
    BASE_URL,
    MetabaseAPI,
    _list_payload,
    parse_dashboard_spec,
)
from pathlib import Path


VISUALS = {
    "Daily engagement overview": (
        "line",
        {
            "graph.dimensions": ["activity_date"],
            "graph.metrics": ["watch_hours", "dau", "mau"],
            "graph.x_axis.scale": "timeseries",
        },
    ),
    "Top 10 titles by language": (
        "bar",
        {
            "graph.dimensions": ["title", "language"],
            "graph.metrics": ["viewers"],
        },
    ),
    "Current subscription mix": (
        "bar",
        {
            "graph.dimensions": ["plan", "status"],
            "graph.metrics": ["users"],
        },
    ),
    "Live session windows (Q9)": (
        "line",
        {
            "graph.dimensions": ["viewing_date", "language"],
            "graph.metrics": ["watched_hours"],
            "graph.x_axis.scale": "timeseries",
        },
    ),
    "Live trending titles (Q17)": (
        "bar",
        {
            "graph.dimensions": ["content_id", "language"],
            "graph.metrics": ["unique_viewers"],
        },
    ),
    "Live ad delivery status (Q10)": (
        "bar",
        {
            "graph.dimensions": ["activity_date", "delivery_status"],
            "graph.metrics": ["impressions"],
            "graph.x_axis.scale": "timeseries",
        },
    ),
    "DLQ records by source and reason": (
        "bar",
        {
            "graph.dimensions": ["source_topic", "reason_code"],
            "graph.metrics": ["invalid_records"],
        },
    ),
    "Latest stream health by query/topic": (
        "line",
        {
            "graph.dimensions": ["metric_ts", "topic"],
            "graph.metrics": ["consumer_lag"],
            "graph.x_axis.scale": "timeseries",
        },
    ),
    "Hourly ad fill rate": (
        "line",
        {
            "graph.dimensions": ["hour_start"],
            "graph.metrics": ["fill_rate"],
            "graph.x_axis.scale": "timeseries",
        },
    ),
    "Regional CDN cost": (
        "row",
        {
            "graph.dimensions": ["region", "cdn"],
            "graph.metrics": ["cost_inr"],
        },
    ),
    "Revenue reconciliation": (
        "scalar",
        {
            "scalar.field": "charge_amount_inr",
        },
    ),
    "Partner royalties and minimum guarantee": (
        "row",
        {
            "graph.dimensions": ["partner_id"],
            "graph.metrics": ["revenue_share_inr", "guarantee_topup_inr"],
        },
    ),
    "DQ pass rate and failed rows": (
        "bar",
        {
            "graph.dimensions": ["rule_name"],
            "graph.metrics": ["pass_rate"],
        },
    ),
    "Subscription churn": (
        "pie",
        {
            "pie.dimension": "churn_type",
            "pie.metric": "users",
        },
    ),
}


# (row, column, width, height), on Metabase's 24-column grid.
LAYOUTS = {
    "Executive OTT Performance": {
        "Daily engagement overview": (0, 0, 24, 8),
        "Top 10 titles by language": (8, 0, 12, 9),
        "Current subscription mix": (8, 12, 12, 9),
        "Payment failures in seven-day grace": (17, 0, 12, 7),
        "Daily campaign spend vs budget": (17, 12, 12, 8),
    },
    "Streaming & Delivery Operations": {
        "Live session windows (Q9)": (0, 0, 12, 8),
        "Live trending titles (Q17)": (0, 12, 12, 8),
        "Live ad delivery status (Q10)": (8, 0, 12, 8),
        "Orphan impressions": (8, 12, 12, 8),
        "DLQ records by source and reason": (16, 0, 12, 7),
        "Latest stream health by query/topic": (16, 12, 12, 7),
        "Hourly ad fill rate": (23, 0, 12, 8),
        "Ad delivery exceptions": (23, 12, 12, 8),
        "Regional CDN cost": (31, 0, 24, 9),
    },
    "Finance & Data Quality": {
        "Revenue reconciliation": (0, 0, 8, 6),
        "Partner royalties and minimum guarantee": (0, 8, 16, 8),
        "DQ pass rate and failed rows": (8, 0, 12, 8),
        "Published board variance (0.5% tolerance)": (8, 12, 12, 8),
        "Subscription churn": (16, 0, 12, 8),
        "Live ad pacing alerts": (16, 12, 12, 8),
    },
}


def main(apply_changes=False):
    api = MetabaseAPI(BASE_URL)
    api.wait_until_ready()
    api.authenticate()

    cards = _list_payload(api.request("GET", "/api/card"))
    cards_by_name = {c.get("name"): c for c in cards}
    cards_by_id = {c.get("id"): c for c in cards}

    specs = parse_dashboard_spec(
        Path("config/dashboard/streambharat-metabase-questions.md")
    )

    print("METABASE VISUAL REFINEMENT")
    print("Mode:", "APPLY" if apply_changes else "DRY RUN")

    missing = []

    # Update the visual type and settings of existing saved questions.
    for dashboard in specs:
        for question in dashboard["questions"]:
            name = f"{dashboard['name']} — {question['name']}"
            card = cards_by_name.get(name)

            if not card:
                missing.append(name)
                continue

            display, settings = VISUALS.get(
                question["name"], ("table", {})
            )

            print(f"  {dashboard['name']} / {question['name']}: {display}")

            if apply_changes:
                api.request(
                    "PUT",
                    f"/api/card/{card['id']}",
                    {
                        "display": display,
                        "visualization_settings": settings,
                    },
                )

    if missing:
        raise RuntimeError(
            "Missing saved questions:\n" + "\n".join(missing)
        )

    # Reposition existing dashcards while preserving all existing cards.
    for dashboard in specs:
        dashboard_name = dashboard["name"]
        dashboard_obj = next(
            (
                d for d in _list_payload(api.request("GET", "/api/dashboard"))
                if d.get("name") == dashboard_name
            ),
            None,
        )
        if dashboard_obj is None:
            raise RuntimeError(f"Missing dashboard: {dashboard_name}")

        dashboard_id = dashboard_obj["id"]
        details = api.request("GET", f"/api/dashboard/{dashboard_id}")

        updated_dashcards = []

        for dc in details.get("dashcards", []):
            card_id = dc.get("card_id")
            card = cards_by_id.get(card_id)

            if card is None:
                raise RuntimeError(
                    f"Dashboard {dashboard_name}: missing card {card_id}"
                )

            prefix = dashboard_name + " — "
            card_name = card.get("name", "")
            question_name = (
                card_name[len(prefix):]
                if card_name.startswith(prefix)
                else card_name
            )

            layout = LAYOUTS.get(dashboard_name, {}).get(question_name)

            row = dc.get("row", 0)
            col = dc.get("col", 0)
            width = dc.get("size_x", 12)
            height = dc.get("size_y", 6)

            if layout:
                row, col, width, height = layout

            updated_dashcards.append({
                "id": dc["id"],
                "card_id": card_id,
                "row": row,
                "col": col,
                "size_x": width,
                "size_y": height,
                "parameter_mappings": dc.get("parameter_mappings", []),
                "series": dc.get("series", []),
                "visualization_settings": dc.get(
                    "visualization_settings", {}
                ),
            })

        print(
            f"  Layout: {dashboard_name} "
            f"({len(updated_dashcards)} existing cards)"
        )

        if apply_changes:
            payload = {
                "name": details["name"],
                "description": details.get("description"),
                "collection_id": details.get("collection_id"),
                "parameters": details.get("parameters", []),
                "dashcards": updated_dashcards,
            }
            if "tabs" in details:
                payload["tabs"] = details["tabs"]

            api.request(
                "PUT",
                f"/api/dashboard/{dashboard_id}",
                payload,
            )

    print("\nRefinement", "APPLIED" if apply_changes else "READY")
    if not apply_changes:
        print("Review this plan, then rerun with --apply.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply visualizations and dashboard layouts",
    )
    args = parser.parse_args()

    try:
        main(args.apply)
    except Exception as exc:
        print(f"Metabase refinement failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
