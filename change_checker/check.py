"""Catch a dbt change that passes every test but makes downstream numbers wrong.

    python change_checker/check.py impact fct_service_requests.is_overdue
    python change_checker/check.py compare

`impact` lists everything downstream of a model or column, and who owns it.
`compare` builds the models twice from the same frozen sample, once as they were
on main and once as they are now, and compares every table. A difference that
expected_changes.yml does not list, or that lands outside its stated range,
blocks. How and why: docs/adr/019-change-checker.md.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import yaml

HERE = Path(__file__).resolve().parent
SAMPLE = HERE / "sample"
PLAN = "change_checker/expected_changes.yml"
WORKFLOW = "change-check.yml"
MODEL_PATHS = ("local", "dbt", "config")   # what a model change can touch
BUILD_PATHS = ("local", "config")          # what a build needs
SCHEMAS = ("gold", "snapshots")
DB_NAME = "nyc311_local"                   # the catalog name sources.yml expects
MOVES = ("up", "down", "added", "removed", "retyped")
ENTRY_FIELDS = {"column", "reason", "direction", "range", "allow_blanks"}
# Tables with no uniqueness test to read a key from.
EXTRA_KEYS = {"int_service_requests_cleaned": ["service_request_id"],
              "agency_snapshot": ["dbt_scd_id"]}

sys.path.insert(0, str(HERE.parent / "local"))
from dbt_exec import dbt_executable  # noqa: E402


class CheckError(Exception):
    """The check could not finish. Always blocks: no result is not a pass."""


def git(repo, *args, check=True) -> str:
    r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=False)
    if check and r.returncode:
        raise CheckError(f"git {' '.join(args)} failed: {r.stderr.strip()}")
    return r.stdout


# ── Build ─────────────────────────────────────────────────────────────────────

def export(repo, ref, dest) -> None:
    """Copy the model files into dest: from a commit, or as they are on disk
    (ref=None), so uncommitted work is checked too."""
    dest.mkdir(parents=True)
    if ref:
        tar = subprocess.run(["git", "-C", str(repo), "archive", ref, *BUILD_PATHS],
                             capture_output=True, check=False)
        if tar.returncode:
            raise CheckError(f"cannot read {ref}: {tar.stderr.decode().strip()}")
        subprocess.run(["tar", "-x", "-C", str(dest)], input=tar.stdout, check=True)
        return
    for f in git(repo, "ls-files", "-co", "--exclude-standard", "-z", "--", *BUILD_PATHS).split("\0"):
        if f and (Path(repo) / f).is_file():
            (dest / f).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(Path(repo) / f, dest / f)


def dbt(project, *args) -> None:
    exe = dbt_executable()
    if not exe:
        raise CheckError("dbt is not installed for this Python")
    r = subprocess.run([exe, *args, "--project-dir", ".", "--profiles-dir", ".", "--no-version-check"],
                       cwd=project, capture_output=True, text=True, check=False)
    if r.returncode:
        raise CheckError(f"dbt {args[0]} failed:\n{(r.stdout + r.stderr)[-3000:]}")


def install_packages(repo, project) -> None:
    """Reuse the developer's installed dbt packages when the lock file matches."""
    have, lock = Path(repo) / "local", "package-lock.yml"
    if (have / "dbt_packages/dbt_utils").is_dir() and (have / lock).read_text() == (project / lock).read_text():
        shutil.copytree(have / "dbt_packages", project / "dbt_packages")
    else:
        dbt(project, "deps")


def build(repo, src) -> tuple:
    """Build src/local from the frozen sample. Returns (database, manifest)."""
    project, db = src / "local", src / f"{DB_NAME}.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA silver; CREATE SCHEMA snapshots")
    for f in SAMPLE.glob("*.parquet"):
        # The agency history is loaded, not rebuilt: a rebuild stamps it with
        # the current time and changes every agency_key.
        schema = "snapshots" if f.stem == "agency_snapshot" else "silver"
        con.execute(f"CREATE TABLE {schema}.{f.stem} AS FROM '{f}'")
    con.close()
    # One thread, so averages add up in the same order every time.
    (project / "profiles.yml").write_text(
        f"nyc311_local:\n  target: local\n  outputs:\n    local:\n      type: duckdb\n"
        f"      path: \"{db}\"\n      schema: gold\n      threads: 1\n"
        f"      settings: {{threads: 1}}\n")
    install_packages(repo, project)
    # Tests are left out: CI runs them already, and one failing test would stop
    # the tables after it from being built and compared.
    dbt(project, "build", "--exclude-resource-type", "test")
    con = duckdb.connect(str(db))
    for schema, view in con.execute("SELECT schema_name, view_name FROM duckdb_views() "
                                    "WHERE NOT internal").fetchall():
        # Views become tables so both databases can be opened side by side.
        con.execute(f"CREATE TABLE {schema}.tmp_view AS FROM {schema}.{view}; DROP VIEW {schema}.{view};"
                    f"ALTER TABLE {schema}.tmp_view RENAME TO {view}")
    con.close()
    return db, json.loads((project / "target/manifest.json").read_text())


# ── Compare ───────────────────────────────────────────────────────────────────

def table_keys(manifest) -> dict:
    """{table: key columns}, read from the project's own uniqueness tests."""
    keys = {}
    for t in manifest["nodes"].values():
        meta = t.get("test_metadata") or {}
        node = manifest["nodes"].get(t.get("attached_node") or "")
        if node and meta.get("name") == "unique":
            keys.setdefault(node["name"], [meta["kwargs"]["column_name"]])
        elif node and meta.get("name") == "unique_combination_of_columns":
            keys.setdefault(node["name"], meta["kwargs"]["combination_of_columns"])
    return {**EXTRA_KEYS, **keys}


def q(name) -> str:
    return '"' + name.replace('"', '""') + '"'


def compare(before_db, after_db, keys) -> tuple:
    """Every difference between two builds, as a list of dicts, and the number of
    tables compared."""
    con = duckdb.connect()
    con.execute(f"ATTACH '{before_db}' AS b (READ_ONLY); ATTACH '{after_db}' AS a (READ_ONLY)")

    def columns(side):
        out = {}
        for schema, table, col, typ in con.execute(
                "SELECT schema_name, table_name, column_name, data_type FROM duckdb_columns() "
                "WHERE database_name = ? AND list_contains(?, schema_name) ORDER BY column_index",
                [side, list(SCHEMAS)]).fetchall():
            out.setdefault((schema, table), {})[col] = typ
        return out

    before, after, changes = columns("b"), columns("a"), []
    for schema, table in sorted(before.keys() | after.keys()):
        old, new = before.get((schema, table)), after.get((schema, table))
        if not old or not new:
            side = "a" if new else "b"
            n = con.execute(f"SELECT count(*) FROM {side}.{schema}.{table}").fetchone()[0]
            changes.append({"column": f"{table}.(table)", "kind": "added" if new else "removed", "rows": n,
                            "before": None if new else n, "after": n if new else None, "measure": n})
            continue
        changes += compare_table(con, schema, table, old, new, keys.get(table))
    return changes, len(before.keys() | after.keys())


def compare_table(con, schema, table, old, new, key) -> list:
    b, a, changes = f"b.{schema}.{table}", f"a.{schema}.{table}", []

    def one(sql):
        return con.execute(sql).fetchone()

    n_b, n_a = one(f"SELECT count(*) FROM {b}")[0], one(f"SELECT count(*) FROM {a}")[0]
    row_change = {"column": f"{table}.(rows)", "kind": "rows", "before": n_b, "after": n_a, "measure": n_a}
    keyed = key and set(key) <= old.keys() and set(key) <= new.keys()
    if keyed:
        cols = ", ".join(map(q, key))
        dup_b, dup_a = (one(f"SELECT count(*) FROM (SELECT 1 FROM {t} GROUP BY {cols} HAVING count(*) > 1)")[0]
                        for t in (b, a))
        if dup_a and not dup_b:
            # Never allowable: joined rows would be counted twice downstream.
            return [{**row_change, "rows": dup_a, "fatal": f"{', '.join(key)} is no longer unique"}]
        keyed = not dup_b
    if not keyed:
        if old == new:
            gone, extra = (one(f"SELECT count(*) FROM (FROM {x} EXCEPT ALL FROM {y})")[0] for x, y in ((b, a), (a, b)))
        else:
            gone, extra = n_b, n_a
        return [{**row_change, "rows": gone + extra, "gone": gone, "extra": extra,
                 "note": "no usable key, whole rows compared"}] if gone or extra else []

    on = " AND ".join(f"b.{q(k)} IS NOT DISTINCT FROM a.{q(k)}" for k in key)
    gone = one(f"SELECT count(*) FROM {b} b WHERE NOT EXISTS (SELECT 1 FROM {a} a WHERE {on})")[0]
    extra = one(f"SELECT count(*) FROM {a} a WHERE NOT EXISTS (SELECT 1 FROM {b} b WHERE {on})")[0]
    if gone or extra:
        changes.append({**row_change, "rows": gone + extra, "gone": gone, "extra": extra})

    for col in [*old, *(c for c in new if c not in old)]:
        name, c = f"{table}.{col}", q(col)
        if col not in old or col not in new:
            side, typ, kind = (a, new[col], "added") if col in new else (b, old[col], "removed")
            filled = one(f"SELECT count({c}) FROM {side}")[0]
            stat = summary(one, side, c, typ)
            changes.append({"column": name, "kind": kind, "rows": filled,
                            "before": None if kind == "added" else stat, "after": stat if kind == "added" else None,
                            "measure": stat if is_number(typ) and kind == "added" else filled})
            continue
        typ, retyped = old[col], old[col] != new[col]
        av = f"TRY_CAST(a.{c} AS {typ})" if retyped else f"a.{c}"
        rows, up, down, blanked, filled = one(
            f"SELECT count(*) FILTER (b.{c} IS DISTINCT FROM {av}), count(*) FILTER ({av} > b.{c}), "
            f"count(*) FILTER ({av} < b.{c}), count(*) FILTER (b.{c} IS NOT NULL AND {av} IS NULL), "
            f"count(*) FILTER (b.{c} IS NULL AND {av} IS NOT NULL) FROM {b} b JOIN {a} a ON {on}")
        if not rows and not retyped:
            continue
        changes.append({
            "column": name, "kind": "retyped" if retyped else "values", "rows": rows, "up": up, "down": down,
            "blanked": blanked, "filled": filled, "before": summary(one, b, c, typ), "after": summary(one, a, c, new[col]),
            "measure": summary(one, a, c, new[col]) if is_number(new[col]) else rows,
            "note": f"{old[col]} to {new[col]}" if retyped else None,
            "example": one(f"SELECT CAST(b.{c} AS VARCHAR), CAST(a.{c} AS VARCHAR), count(*) FROM {b} b JOIN {a} a "
                           f"ON {on} WHERE b.{c} IS DISTINCT FROM {av} GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2 LIMIT 1"),
        })
    return changes


def is_number(typ) -> bool:
    return typ == "BOOLEAN" or bool(re.match(r"U?(TINY|SMALL|BIG|HUGE)?INT|FLOAT|DOUBLE|DECIMAL", typ))


def summary(one, table, col, typ):
    """The number shown for a column: its average, the share that is true, or
    for text and dates how many distinct and blank values."""
    if typ == "BOOLEAN":
        return one(f"SELECT avg(CAST({col} AS INT)) FROM {table}")[0]
    if is_number(typ):
        return one(f"SELECT CAST(avg({col}) AS DOUBLE) FROM {table}")[0]
    distinct, blank = one(f"SELECT count(DISTINCT {col}), count(*) - count({col}) FROM {table}")
    return f"{distinct:,} distinct, {blank:,} blank"


# ── Judge ─────────────────────────────────────────────────────────────────────

def load_plan(text) -> tuple:
    """(entries by column, problems). An unreadable plan is a problem, never an
    empty plan."""
    try:
        doc = yaml.safe_load(text) or {}
        items = doc.get("changes") or []
        assert isinstance(items, list)
    except (yaml.YAMLError, AttributeError, AssertionError) as exc:
        return {}, [f"{PLAN} cannot be read: {exc or 'changes must be a list'}"]
    entries, problems = {}, []
    for i, e in enumerate(items, 1):
        if not isinstance(e, dict) or not isinstance(e.get("column"), str):
            problems.append(f"plan entry {i} has no column")
            continue
        col, rng, move = e["column"], e.get("range"), e.get("direction")
        bad = []
        if set(e) - ENTRY_FIELDS:
            bad.append(f"unknown field {', '.join(sorted(map(str, set(e) - ENTRY_FIELDS)))}")
        if not str(e.get("reason") or "").strip():
            bad.append("no reason")
        if move is None and rng is None:
            bad.append("needs a direction or a range")
        if move is not None and move not in MOVES:
            bad.append(f"direction must be one of {', '.join(MOVES)}")
        if rng is not None:
            numbers = isinstance(rng, list) and [x for x in rng if type(x) in (int, float)]
            if not numbers or len(rng) != 2 or len(numbers) != 2 or rng[0] > rng[1]:
                bad.append("range must be [low, high]")
        if col in entries:
            bad.append("listed twice")
        problems += [f"plan entry {col}: {b}" for b in bad]
        entries[col] = e
    return entries, problems


def verdict(change, entry) -> str:
    """Why this change blocks, or '' when the plan covers it."""
    if change.get("fatal"):
        return change["fatal"]
    if entry is None:
        return "not in the plan"
    move, rng, kind = entry.get("direction"), entry.get("range"), change["kind"]
    if kind in ("added", "removed", "retyped") and move != kind:
        return f"was {kind}; the plan must say so with direction: {kind}"
    if move in ("added", "removed", "retyped") and move != kind:
        return f"plan says {move}, but it was not"
    if kind == "rows":
        if move == "up" and change["gone"] or move == "down" and change["extra"]:
            return f"plan says {move}, but {change['extra']:,} rows appeared and {change['gone']:,} disappeared"
    elif kind == "values":
        blanks = change["blanked"] + change["filled"]
        if blanks and not entry.get("allow_blanks"):
            return f"{change['blanked']:,} values became blank and {change['filled']:,} stopped being blank"
        wrong = {"up": change["down"], "down": change["up"]}.get(move, 0)
        if wrong:
            return f"plan says {move}, but {wrong:,} rows moved the other way"
    if rng and (change["measure"] is None or not rng[0] <= change["measure"] <= rng[1]):
        return f"landed on {show(change['measure'])}, outside {rng[0]} to {rng[1]}"
    return ""


def judge(changes, entries, problems) -> tuple:
    """(rows for the report, reasons to block)."""
    rows, blocks = [], list(problems)
    for c in changes:
        why = verdict(c, entries.get(c["column"]))
        rows.append((c, entries.get(c["column"]), why))
        if why:
            blocks.append(f"{c['column']}: {why}")
    found = {c["column"] for c in changes}
    blocks += [f"{col}: listed in the plan, but nothing changed" for col in entries if col not in found]
    return rows, blocks


# ── Flags: things a reviewer should know, shown first. They do not block. ─────

def plan_order_flags(repo, base, entries) -> list:
    """Was the plan committed before the code, and left alone afterwards?"""
    if not entries:
        return []
    commits = git(repo, "rev-list", "--reverse", "--topo-order", "--no-merges", f"{base}..HEAD").split()

    def touching(*paths):
        hits = set(git(repo, "rev-list", "--no-merges", f"{base}..HEAD", "--", *paths).split())
        return [i for i, c in enumerate(commits) if c in hits]

    plan, code = touching(PLAN), touching(*MODEL_PATHS)
    flags = []
    if git(repo, "status", "--porcelain", "--", PLAN).strip():
        flags.append("The plan has edits that are not committed yet.")
    if code and (not plan or plan[0] >= code[0]):
        flags.append("The plan was not committed before the code change.")
    if code and plan and any(p > code[0] for p in plan if p != plan[0]):
        flags.append("The plan was edited after the code change was committed.")
    return flags


def gh_api(path, *args) -> tuple:
    r = subprocess.run(["gh", "api", path, *args], capture_output=True, text=True, check=False)
    return r.returncode, r.stdout, r.stderr


def plan_edited_flags(plan_text, api=gh_api) -> list:
    """In CI: did an earlier check of this pull request see a different plan?
    Asks GitHub rather than git, because a force-push rewrites git history."""
    if not os.environ.get("PR_CREATED_AT"):
        return []
    repo, branch = os.environ["GITHUB_REPOSITORY"], os.environ["PR_BRANCH"]
    unknown = "Could not find out whether the plan was edited after a check ran: "
    code, out, err = api(f"repos/{repo}/actions/workflows/{WORKFLOW}/runs", "--method", "GET", "--paginate",
                         "-f", f"branch={branch}", "-f", "event=pull_request",
                         "-f", f"created=>={os.environ['PR_CREATED_AT']}", "--jq",
                         '.workflow_runs[] | select(.conclusion == "success" or .conclusion == "failure")'
                         ' | [.head_sha, .html_url] | @tsv')
    if code:
        # A workflow that is not on main yet has no run list to ask for.
        return [unknown + err.strip()]
    for sha, url in dict(line.split("\t") for line in out.splitlines()).items():
        code, text, err = api(f"repos/{repo}/contents/{PLAN}?ref={sha}", "-H", "Accept: application/vnd.github.raw")
        if code and "404" not in err:
            return [unknown + err.strip()]
        if (text if not code else "") != plan_text:
            return [f"THE PLAN WAS EDITED AFTER A CHECK RAN. [An earlier check]({url}) of {sha[:7]} saw a different plan."]
    return []


def scope_flags(repo, base) -> list:
    changed = git(repo, "diff", "--name-only", base).split("\n")
    flags = []
    if own := [f for f in changed if f.startswith("change_checker/") and f != PLAN or f.endswith(WORKFLOW)]:
        flags.append(f"This change edits the checker itself ({len(own)} files). Review those by hand.")
    if other := [f for f in changed if re.fullmatch(r"local/[^/]+\.(py|txt)", f)]:
        flags.append(f"Not covered by this check: {', '.join(other)}. It starts after the Python cleaning step, "
                     "and builds both versions with the same packages.")
    return flags


# ── Report ────────────────────────────────────────────────────────────────────

def show(v) -> str:
    if v is None:
        return "none"
    return v if isinstance(v, str) else f"{v:,}" if isinstance(v, int) else f"{v:,.4g}" if abs(v) < 1000 else f"{v:,.0f}"


def expected(entry) -> str:
    if not entry:
        return "nothing"
    parts = [entry["direction"]] if entry.get("direction") else []
    if entry.get("range"):
        parts.append("{} to {}".format(*entry["range"]))
    return ", ".join(parts)


def report(rows, blocks, flags, n_tables, seconds) -> str:
    out = [f"# Change check: {'BLOCKED' if blocks else 'PASSED'}", ""]
    out += [f"> **Flag:** {f}\n" for f in flags]
    if blocks:
        out += ["**Why it is blocked**", "", *(f"- {b}" for b in blocks), ""]
    out += [f"{len(rows)} differences across {n_tables} tables, in {seconds:.0f} seconds. Numbers come from the "
            "frozen sample, not the city's totals.", ""]
    if rows:
        out += ["| | Column | Rows changed | Before | After | Most common change | Plan expected |",
                "|---|---|---|---|---|---|---|"]
        for c, e, why in rows:
            ex = c.get("example")
            cells = [show(v if v is None else str(v)[:40]) for v in (ex[:2] if ex else ())]
            common = f"{cells[0]} → {cells[1]} ({ex[2]:,} rows)" if ex else c.get("note") or ""
            out.append(f"| {'❌' if why else '✅'} | `{c['column']}` | {c['rows']:,} | {show(c['before'])} | "
                       f"{show(c['after'])} | {common.replace('|', '/')} | {expected(e)} |")
        out += ["", "Before and after are averages for numbers, the share that is true for yes/no columns, and "
                    "distinct and blank values for text and dates."]
        if reasons := [f"- `{c['column']}`: {e['reason']}" for c, e, _ in rows if e and e.get("reason")]:
            out += ["", "**Reasons given in the plan**", "", *reasons]
    return "\n".join(out) + "\n"


# ── Commands ──────────────────────────────────────────────────────────────────

def merge_base(repo, base) -> str:
    return git(repo, "merge-base", base, "HEAD").strip()


def run_compare(repo, base, extra_flags=()) -> tuple:
    """(report text, blocked)."""
    start, base = time.monotonic(), merge_base(repo, base)
    plan_file = Path(repo) / PLAN
    plan_text = plan_file.read_text() if plan_file.exists() else ""
    flags = list(extra_flags)
    if plan_text == git(repo, "show", f"{base}:{PLAN}", check=False):
        entries, problems = {}, []     # left over from an earlier change: it approves nothing here
    else:
        entries, problems = load_plan(plan_text)
        flags += plan_edited_flags(plan_text)
    flags += plan_order_flags(repo, base, entries) + scope_flags(repo, base)
    with tempfile.TemporaryDirectory() as tmp:
        sides = [(Path(tmp) / "before", base), (Path(tmp) / "after", None)]
        for path, ref in sides:
            export(repo, ref, path)
        with ThreadPoolExecutor() as pool:
            (before, manifest), (after, _) = pool.map(lambda s: build(repo, s[0]), sides)
        changes, n_tables = compare(before, after, table_keys(manifest))
    rows, blocks = judge(changes, entries, problems)
    return report(rows, blocks, flags, n_tables, time.monotonic() - start), bool(blocks)


def owner(node) -> str:
    who = node.get("owner") or (node.get("config", {}).get("meta") or {}).get("owner")
    if isinstance(who, dict):
        who = who.get("name") or who.get("email")
    return who or "NO OWNER"


def impact(manifest, target) -> str:
    """Everything downstream of a model or model.column, with owners."""
    name, _, column = target.partition(".")
    nodes = {**manifest["nodes"], **manifest["exposures"]}
    start = [i for i, n in nodes.items() if n["name"] == name and n["resource_type"] != "test"]
    if not start:
        raise CheckError(f"no model called {name}")

    def mentions(node):
        text = (node.get("raw_code") or "") + " ".join(node.get("columns") or {})
        return re.search(rf"\b{re.escape(column)}\b", text) is not None

    if column and not mentions(nodes[start[0]]):
        raise CheckError(f"{name} has no column called {column}")
    seen, queue = [], list(start)
    while queue:
        for child in manifest["child_map"].get(queue.pop(0), []):
            if child in nodes and child not in seen and nodes[child]["resource_type"] != "test":
                seen.append(child)
                queue.append(child)
    out = [f"{target}   owner: {owner(nodes[start[0]])}", f"{len(seen)} downstream:"]
    for i in seen:
        n = nodes[i]
        note = f"   names {column}" if column and n["resource_type"] != "exposure" and mentions(n) else ""
        out.append(f"  {n['resource_type']:<9} {n.get('label') or n['name']}   owner: {owner(n)}{note}")
    if column:
        out.append(f"Anything listed can be affected. 'names {column}' marks the ones that read it directly; "
                   "a renamed or derived column is not traced.")
    return "\n".join(out)


def run_impact(repo, target) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "now"
        export(repo, None, src)
        install_packages(repo, src / "local")
        dbt(src / "local", "parse")
        return impact(json.loads((src / "local/target/manifest.json").read_text()), target)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repo", default=str(HERE.parent), help="the repository to check")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("impact").add_argument("target", metavar="MODEL[.COLUMN]")
    cmp = sub.add_parser("compare")
    cmp.add_argument("--base", default="origin/main")
    cmp.add_argument("--report", help="also append the report to this file")
    cmp.add_argument("--flag", action="append", default=[], help="a note to show at the top")
    args = ap.parse_args()
    try:
        if args.cmd == "impact":
            print(run_impact(args.repo, args.target))
            return 0
        text, blocked = run_compare(args.repo, args.base, args.flag)
    except CheckError as exc:
        text, blocked = f"# Change check: BLOCKED\n\nThe check could not finish.\n\n```\n{exc}\n```\n", True
    print(text)
    if getattr(args, "report", None):
        with open(args.report, "a") as fh:
            fh.write(text)
    return int(blocked)


if __name__ == "__main__":
    sys.exit(main())
