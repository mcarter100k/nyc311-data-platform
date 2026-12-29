"""The change checker (ADR 019): what it must block, and what it must allow.

Each version of the models is built once from the frozen sample, then judged
against different plans.
"""

import json
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb", reason="duckdb not installed")
pytest.importorskip("dbt.adapters.duckdb", reason="dbt-duckdb not installed")

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "change_checker"))
import check  # noqa: E402

CLEANED = "models/intermediate/int_service_requests_cleaned.sql"
FACT = "models/marts/fct_service_requests.sql"
AGENCY = "models/marts/dim_agency.sql"
OVERDUE = "when r.resolution_days > 30    then true"

# name: (file, text to find, replacement)
VERSIONS = {
    "same": None,
    "comment": (CLEANED, "-- Calendar days (midnights crossed)", "-- Whole calendar days (midnights crossed)"),
    "hours": (CLEANED, "then datediff('day', created_date, closed_date)",
              "then datediff('hour', created_date, closed_date)"),
    "overdue_3": (FACT, OVERDUE, OVERDUE.replace("30", "3 ")),
    "overdue_20": (FACT, OVERDUE, OVERDUE.replace("30", "20")),
    # Leaves a five-day hole after a rename. No dbt test notices.
    "agency_gap": (AGENCY, "else effective_date", "else effective_date + 5"),
    # Rows dropped, and values blanked.
    "rows_lost": (CLEANED, "or resolution_days >= 0", "or resolution_days between 0 and 20"),
    "blanked": (FACT, OVERDUE, "when r.resolution_days > 30    then null"),
}

HOURS_COLUMNS = {
    "int_service_requests_cleaned.resolution_days",      # the column that was edited
    "fct_service_requests.resolution_days",
    "fct_service_requests.is_overdue",
    "fct_daily_volume.requests_closed_within_window",
    "fct_daily_volume.requests_open_past_window",
    "fct_daily_volume.pct_closed_within_window",
    "fct_daily_volume.pct_actioned_within_window",
    "fct_daily_volume.avg_resolution_days_within_window",
}


@pytest.fixture(scope="module")
def changes(tmp_path_factory):
    """{version: differences from the current models}."""
    work = tmp_path_factory.mktemp("change_checker")

    def make(name):
        src = work / name
        check.export(ROOT, None, src)
        if VERSIONS.get(name):
            path, old, new = VERSIONS[name]
            text = (src / "local" / path).read_text()
            assert text.count(old) == 1, f"{name}: the text to change is not in {path} exactly once"
            (src / "local" / path).write_text(text.replace(old, new))
        return check.build(ROOT, src)

    with ThreadPoolExecutor(4) as pool:
        built = dict(zip(["base", *VERSIONS], pool.map(make, ["base", *VERSIONS]), strict=True))
    keys = check.table_keys(built["base"][1])
    out = {n: check.compare(built["base"][0], built[n][0], keys)[0] for n in VERSIONS}
    out["manifest"] = built["base"][1]
    return out


def judge(changes, *entries):
    plan, problems = check.load_plan(json.dumps({"changes": list(entries)}))
    return check.judge(changes, plan, problems)[1]


def entry(column, **fields):
    return {"column": column, "reason": "test", **fields}


@pytest.fixture(scope="module")
def plan_20_days():
    """The plan for a 20-day overdue limit. Its range comes from the sample's raw
    dates, not from running the models, so it can disagree with them."""
    share = duckdb.execute(f"""
        SELECT avg(CAST(closed_date::DATE - created_date::DATE > 20 AS INT))
        FROM '{check.SAMPLE / 'service_requests.parquet'}'
        WHERE status = 'Closed' AND closed_date IS NOT NULL""").fetchone()[0]
    return entry("fct_service_requests.is_overdue", direction="up", range=[share * 0.95, share * 1.05])


# ── Blocks ────────────────────────────────────────────────────────────────────

def test_the_hours_change_is_blocked_and_every_wrong_column_is_named(changes):
    assert {c["column"] for c in changes["hours"]} == HOURS_COLUMNS
    assert len(judge(changes["hours"])) == len(HOURS_COLUMNS)


def test_listing_only_the_edited_column_still_blocks_the_ones_downstream(changes):
    blocks = judge(changes["hours"], entry("int_service_requests_cleaned.resolution_days", direction="up"))
    assert any(b.startswith("fct_daily_volume.pct_closed_within_window: not in the plan") for b in blocks)


def test_an_overdue_limit_of_3_days_is_blocked(changes):
    assert judge(changes["overdue_3"]) == ["fct_service_requests.is_overdue: not in the plan"]


def test_a_listed_change_that_did_not_happen_is_blocked(changes):
    assert judge(changes["same"], entry("fct_service_requests.is_overdue", direction="up")) == [
        "fct_service_requests.is_overdue: listed in the plan, but nothing changed"]


def test_a_listed_column_outside_its_range_is_blocked(changes, plan_20_days):
    """The plan expects the 20-day limit; the code has a 3-day limit."""
    assert ", outside " in judge(changes["overdue_3"], plan_20_days)[0]


def test_a_listed_column_that_moves_the_wrong_way_is_blocked(changes):
    assert "moved the other way" in judge(
        changes["overdue_20"], entry("fct_service_requests.is_overdue", direction="down"))[0]


def test_a_wrong_change_to_dim_agency_is_caught_with_the_history_frozen(changes):
    columns = {c["column"] for c in changes["agency_gap"]}
    assert columns == {"dim_agency.valid_from", "fct_service_requests.agency_id"}
    assert len(judge(changes["agency_gap"])) == 2


def test_lost_rows_are_blocked(changes):
    assert any(b.startswith("fct_service_requests.(rows): not in the plan") for b in judge(changes["rows_lost"]))


def test_values_turning_blank_block_even_when_the_average_is_in_range(changes):
    plan = entry("fct_service_requests.is_overdue", range=[0, 1])
    assert "became blank" in judge(changes["blanked"], plan)[0]
    assert judge(changes["blanked"], {**plan, "allow_blanks": True}) == []


@pytest.mark.parametrize("bad, message", [
    ({"direction": "up"}, "no reason"),
    ({"reason": "x"}, "needs a direction or a range"),
    ({"reason": "x", "direction": "sideways"}, "direction must be one of"),
    ({"reason": "x", "range": [2, 1]}, "range must be"),
    ({"reason": "x", "range": 5}, "range must be"),
    ({"reason": "x", "direction": "up", "rnage": [0, 1]}, "unknown field rnage"),
])
def test_an_incomplete_plan_entry_is_blocked(bad, message):
    assert any(message in p for p in check.load_plan(json.dumps({"changes": [{"column": "a.b", **bad}]}))[1])


def test_an_unreadable_plan_is_blocked():
    assert check.load_plan("changes: [")[1]
    assert check.load_plan("changes: all of them")[1]


def _two_databases(tmp_path, before, after):
    for name, sql in (("b", before), ("a", after)):
        con = duckdb.connect(str(tmp_path / f"{name}.duckdb"))
        con.execute(f"CREATE SCHEMA gold; CREATE TABLE gold.t AS {sql}")
        con.close()
    return check.compare(tmp_path / "b.duckdb", tmp_path / "a.duckdb", {"t": ["id"]})[0]


def test_duplicated_rows_cannot_be_approved(tmp_path):
    found = _two_databases(tmp_path, "SELECT 1 AS id, 5 AS n", "SELECT 1 AS id, 5 AS n FROM range(2)")
    assert "no longer unique" in judge(found, entry("t.(rows)", range=[0, 10]))[0]


def test_added_removed_and_retyped_columns_need_their_own_direction(tmp_path):
    found = _two_databases(tmp_path, "SELECT 1 AS id, 5 AS gone, 7 AS typed",
                           "SELECT 1 AS id, 5 AS fresh, 7.0::DOUBLE AS typed")
    names = {"t.gone": "removed", "t.fresh": "added", "t.typed": "retyped"}
    assert {c["column"]: c["kind"] for c in found} == names
    assert len(judge(found, *(entry(n, range=[0, 10]) for n in names))) == 3
    assert judge(found, *(entry(n, direction=d) for n, d in names.items())) == []


# ── Allows ────────────────────────────────────────────────────────────────────

def test_two_builds_of_the_same_code_are_identical(changes):
    assert changes["same"] == []


def test_a_comment_edit_is_allowed(changes):
    assert judge(changes["comment"]) == []


def test_a_correct_listed_change_is_allowed(changes, plan_20_days):
    assert judge(changes["overdue_20"], plan_20_days) == []


# ── Report, flags, impact ─────────────────────────────────────────────────────

def test_the_report_shows_before_and_after_for_every_changed_column(changes):
    rows, blocks = check.judge(changes["hours"], {}, [])
    lines = check.report(rows, blocks, ["look here"], 14, 6).splitlines()
    assert lines[0] == "# Change check: BLOCKED" and "look here" in lines[2]
    for column in HOURS_COLUMNS:
        cells = next(ln for ln in lines if ln.startswith("| ❌") and f"`{column}`" in ln).split("|")
        before, after = cells[4].strip(), cells[5].strip()
        assert before != after and float(before.replace(",", "")) >= 0 and float(after.replace(",", "")) >= 0


def test_the_report_shows_text_values_that_went_blank(changes):
    line = next(c for c in changes["agency_gap"] if c["column"] == "fct_service_requests.agency_id")
    assert line["before"].endswith(" 0 blank") and line["after"].endswith(f" {line['blanked']} blank")


def test_impact_lists_owners_and_says_when_there_is_none(changes):
    text = check.impact(changes["manifest"], "int_service_requests_cleaned.resolution_days")
    assert "fct_daily_volume   owner: NO OWNER   names resolution_days" in text
    assert "[EXAMPLE] Borough service scorecard   owner: Example owner" in text
    assert "fct_data_quality" not in text
    with pytest.raises(check.CheckError):
        check.impact(changes["manifest"], "fct_daily_volume.no_such_column")


def _git(repo, *args):
    subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                   check=True, capture_output=True)


def _commit(repo, path, text):
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", path)


@pytest.mark.parametrize("order, flag", [
    (["plan", "code"], None),
    (["code", "plan"], "not committed before"),
    (["plan", "code", "plan"], "edited after the code change"),
    (["code"], "not committed before"),
])
def test_plan_order_flags(tmp_path, order, flag):
    _git(tmp_path, "init", "-b", "main")
    _commit(tmp_path, "README", "x")
    _git(tmp_path, "tag", "base")
    for i, what in enumerate(order):
        _commit(tmp_path, check.PLAN if what == "plan" else "local/m.sql", str(i))
    flags = check.plan_order_flags(tmp_path, "base", {"a.b": {}})
    assert flags == [] if flag is None else any(flag in f for f in flags)


def test_a_plan_edited_after_a_check_ran_is_flagged(monkeypatch):
    """Asked of GitHub, so rewriting the branch does not hide it."""
    for k, v in {"PR_CREATED_AT": "2026-01-01T00:00:00Z", "GITHUB_REPOSITORY": "o/r", "PR_BRANCH": "b"}.items():
        monkeypatch.setenv(k, v)

    def api(plan_then, runs="abc1234\thttps://example.com/run\n"):
        return lambda path, *_: (0, runs, "") if path.endswith("/runs") else plan_then

    assert check.plan_edited_flags("new", api((0, "new", ""))) == []
    assert check.plan_edited_flags("new", api((0, "old", ""), runs="")) == []
    assert "EDITED AFTER A CHECK RAN" in check.plan_edited_flags("new", api((0, "old", "")))[0]
    assert "EDITED AFTER A CHECK RAN" in check.plan_edited_flags("new", api((1, "", "HTTP 404")))[0]
    assert "Could not find out" in check.plan_edited_flags("new", api((1, "", "HTTP 500")))[0]


# ── The sample ────────────────────────────────────────────────────────────────

def test_the_sample_is_masked_and_holds_only_complete_days():
    con = duckdb.connect()
    con.execute(f"CREATE VIEW s AS FROM '{check.SAMPLE / 'service_requests.parquet'}'")

    def one(sql):
        return con.execute(sql).fetchone()[0]

    assert one("SELECT count(*) FROM s") > 5000
    assert one("SELECT count(*) FROM s WHERE NOT regexp_full_match(unique_key, 'S[0-9]{6}')") == 0
    assert one("SELECT count(*) FROM s WHERE upper(incident_address) NOT LIKE '%SAMPLE%STREET'") == 0
    assert one("SELECT count(*) FROM s WHERE latitude <> round(latitude, 2) OR longitude <> round(longitude, 2)") == 0
    assert one("""SELECT count(*) FROM (SELECT max(created_date) AS last FROM s GROUP BY created_date::DATE)
                  WHERE last::TIME < TIME '23:00'""") == 0
    # The daily rates publish only for days with 30 complete days after them.
    assert one("SELECT datediff('day', min(created_date), max(created_date)) FROM s") >= 30


# ── The Stop hook ─────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def clone(tmp_path_factory):
    """A small repository holding the current files, with main = HEAD."""
    repo = tmp_path_factory.mktemp("clone")
    for f in check.git(ROOT, "ls-files", "-co", "--exclude-standard", "-z").split("\0"):
        if f and (ROOT / f).is_file():
            (repo / f).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / f, repo / f)
    _git(repo, "init", "-b", "main")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "start")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    if (ROOT / "local/dbt_packages").is_dir():
        shutil.copytree(ROOT / "local/dbt_packages", repo / "local/dbt_packages")
    return repo


def _stop(repo, **event):
    return subprocess.run([sys.executable, str(repo / "change_checker/stop_hook.py")], input=json.dumps(event),
                          capture_output=True, text=True, check=False, env={**os.environ, "PR_CREATED_AT": ""})


def test_the_stop_hook_blocks_a_wrong_change_once_and_ignores_a_clean_tree(clone):
    assert _stop(clone).returncode == 0

    _, old, new = VERSIONS["hours"]
    for side in ("local", "dbt"):
        path = clone / side / CLEANED
        path.write_text(path.read_text().replace(old, new))
    blocked = _stop(clone, stop_hook_active=False)
    assert blocked.returncode == 2
    assert "fct_daily_volume.pct_closed_within_window: not in the plan" in blocked.stderr

    assert _stop(clone, stop_hook_active=True).returncode == 0


def test_setup_keeps_existing_settings_and_can_run_twice(clone):
    settings = clone / ".claude/settings.json"
    settings.parent.mkdir()
    settings.write_text(json.dumps({"model": "mine", "hooks": {"Stop": [{"hooks": [{"command": "other"}]}]}}))
    for _ in range(2):
        subprocess.run([sys.executable, str(clone / "change_checker/setup.py")], check=True, capture_output=True)
    after = json.loads(settings.read_text())
    assert after["model"] == "mine"
    assert [("stop_hook.py" in json.dumps(g)) for g in after["hooks"]["Stop"]] == [False, True]
    assert (clone / ".claude/skills/plan-change/SKILL.md").is_file()
    assert ".claude" not in check.git(clone, "status", "--porcelain")
