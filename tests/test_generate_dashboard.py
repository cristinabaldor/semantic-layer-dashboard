import importlib.util
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "generate_dashboard.py"
spec = importlib.util.spec_from_file_location("generate_dashboard", SCRIPT)
gd = importlib.util.module_from_spec(spec)
sys.modules["generate_dashboard"] = gd
spec.loader.exec_module(gd)

D = "1111111111111111"
E = "2222222222222222"


def tag(*names):
    return [{"name": n} for n in names]


def task(gid, name, tags=(), notes="", subtasks=()):
    return {"gid": gid, "name": name, "tags": tag(*tags), "notes": notes,
            "subtasks": list(subtasks), "section": "1 · Assessments"}


def link(gid):
    return f"https://app.asana.com/0/0/{gid}/f"


def test_row_under_pr_task_counts_for_its_dashboard():
    row = task("r1", "national_percentile", ["measure"])
    pr = task("p1", "PR L1 (Cube): percentile", subtasks=[row])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[pr])
    assert gd.linked_rows([dash])[D]["measures"] == [row]


def test_dimension_row_under_pr_needs_its_tag():
    tagged = task("r1", "quiz number", ["dimension"])
    untagged = task("r2", "value group")
    pr = task("p1", "PR SW2 (Cube): sight words", subtasks=[tagged, untagged])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[pr])
    assert gd.linked_rows([dash])[D]["dimensions"] == [tagged]


def test_row_under_own_dashboard_counts_once():
    row = task("r1", "pct_proficient", ["measure"], notes=f"Used by: {link(D)} {link(E)}")
    holder = task("h1", "Already in Cube", subtasks=[row])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[holder])
    other = task(E, "APM Dashboard", ["dashboard"])
    linked = gd.linked_rows([dash, other])
    assert linked[D]["measures"] == [row]
    assert linked[E]["measures"] == [row]


def test_table_rows_still_read():
    row = task("r1", "Sight word", notes=f"Used by: {link(D)}")
    table = task("t1", "fct_sight_words", subtasks=[row])
    dash = task(D, "Literacy Dashboard", ["dashboard"])
    assert gd.linked_rows([table, dash])[D]["dimensions"] == [row]


def test_build_dashboard_does_not_repeat_direct_measures():
    direct = task("m1", "% Proficient", ["measure"])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[direct])
    out = gd.build_dashboard(dash, gd.linked_rows([dash]).get(D, {"measures": [], "dimensions": []}), [])
    assert [m["name"] for m in out["measures"]] == ["% Proficient"]


def test_rows_three_levels_below_a_dashboard_count():
    row = {"gid": "R", "name": "pct_tier", "tags": [{"name": "measure"}], "notes": "", "subtasks": []}
    work = {"gid": "W", "name": "#7001 | feat(dbt): add tier · fct_x", "tags": [], "subtasks": [row]}
    hub = {"gid": "H", "name": "#6461 | feat(cube): build Literacy Dashboard in Cube", "tags": [], "subtasks": [work]}
    dash = {"gid": "D", "name": "Literacy Dashboard", "tags": [{"name": "dashboard"}],
            "section": "1 · Assessments", "notes": "x", "subtasks": [hub]}
    assert [m["gid"] for m in gd.linked_rows([dash])["D"]["measures"]] == ["R"]


def test_deep_row_links_other_dashboards_once():
    row = task("r1", "pct_tier", ["measure"], notes=f"Used by: {link(D)} {link(E)}")
    work = task("w1", "#7001 | work", subtasks=[row])
    hub = task("h1", "#6461 | hub", subtasks=[work])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[hub])
    other = task(E, "APM Dashboard", ["dashboard"])
    linked = gd.linked_rows([dash, other])
    assert linked[D]["measures"] == [row]
    assert linked[E]["measures"] == [row]


def test_rows_are_leaves_and_tables_are_skipped_below_a_dashboard():
    inner = task("x1", "inner", ["measure"])
    row = task("r1", "pct_tier", ["measure"], subtasks=[inner])
    table_row = task("x2", "table row", ["measure"])
    table = task("t1", "fct_x", subtasks=[table_row])
    work = task("w1", "work", subtasks=[row, table])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[work])
    assert gd.linked_rows([dash])[D]["measures"] == [row]


def test_rows_carry_validated_from_their_tag():
    m_yes = task("m1", "% Proficient", ["measure", "validated"])
    m_no = task("m2", "% Tier", ["measure"])
    d_yes = task("d1", "quiz number", ["dimension", "Validated"])
    d_no = task("d2", "value group", ["dimension"])
    dash = task(D, "Literacy Dashboard", ["dashboard"], subtasks=[m_yes, m_no])
    out = gd.build_dashboard(dash, {"measures": [m_yes, m_no], "dimensions": [d_yes, d_no]}, [])
    assert [m["validated"] for m in out["measures"][:2]] == [True, False]
    assert [d["validated"] for d in out["dimensions"]] == [True, False]


def test_dimension_row_directly_under_a_dashboard_counts():
    direct = task("d1", "Grade level", ["dimension"], notes="Use: filter")
    untagged = task("w1", "DDI Suite Dashboard Fixes")
    dash = task(D, "DDI Suite", ["dashboard"], subtasks=[direct, untagged])
    warnings = []
    out = gd.build_dashboard(dash, gd.linked_rows([dash]).get(D, {"measures": [], "dimensions": []}), warnings)
    assert [(d["name"], d["use"]) for d in out["dimensions"]] == [("Grade level", "filter")]
    assert out["measures"] == []
    assert warnings == []


def test_direct_dimension_row_links_other_dashboards_once():
    row = task("d1", "Grade level", ["dimension"], notes=f"Used by: {link(D)}, {link(E)}")
    dash = task(D, "DDI Suite", ["dashboard"], subtasks=[row])
    other = task(E, "APM Dashboard", ["dashboard"])
    linked = gd.linked_rows([dash, other])
    assert linked[E]["dimensions"] == [row]
    assert D not in linked
    empty = {"measures": [], "dimensions": []}
    assert len(gd.build_dashboard(dash, linked.get(D, empty), [])["dimensions"]) == 1
    assert len(gd.build_dashboard(other, linked[E], [])["dimensions"]) == 1
