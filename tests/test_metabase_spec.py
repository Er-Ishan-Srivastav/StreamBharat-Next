import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from bootstrap_metabase import parse_dashboard_spec


def test_metabase_spec_contains_three_dashboards_and_saved_sql_cards():
    dashboards = parse_dashboard_spec(
        Path("config/dashboard/streambharat-metabase-questions.md")
    )
    assert len(dashboards) == 3
    assert all(item["questions"] for item in dashboards)
    names = {
        question["name"]
        for dashboard in dashboards
        for question in dashboard["questions"]
    }
    assert "Daily engagement overview" in names
    assert "Live session windows (Q9)" in names
    assert "Live trending titles (Q17)" in names
    assert "DLQ records by source and reason" in names
    assert "Published board variance (0.5% tolerance)" in names


def test_default_dashcard_layout_stays_within_metabase_24_column_grid():
    from bootstrap_metabase import default_dashcard_layout

    for index in range(30):
        layout = default_dashcard_layout(index)
        assert 0 <= layout["col"] < 24
        assert layout["size_x"] <= 24
        assert layout["col"] + layout["size_x"] <= 24
        assert layout["row"] >= 0
        assert layout["size_y"] > 0


def test_default_dashcard_layout_supports_full_width_cards():
    from bootstrap_metabase import default_dashcard_layout

    assert default_dashcard_layout(0, width=24) == {
        "row": 0, "col": 0, "size_x": 24, "size_y": 6
    }
    assert default_dashcard_layout(1, width=24) == {
        "row": 6, "col": 0, "size_x": 24, "size_y": 6
    }
