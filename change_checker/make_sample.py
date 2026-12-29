"""Rebuild the frozen sample in change_checker/sample/ from a daily-run database.

    python change_checker/make_sample.py path/to/nyc311_local.duckdb

The input is the database a green daily run attaches as an artifact. Rows are
picked to exercise the models, not to represent the city, so averages from the
sample are not findings. See change_checker/README.md for what is masked.
"""

import sys
from pathlib import Path

import duckdb

SAMPLE = Path(__file__).parent / "sample"

# Only the columns stg_service_requests reads. Everything else (tax lot, cross
# streets, state-plane coordinates...) is dropped because it pins down a place.
COLUMNS = """
    k.fake_key AS unique_key, r.created_date, r.closed_date,
    r.resolution_action_updated_date, r.agency, r.agency_name, r.complaint_type,
    r.descriptor, r.location_type, r.incident_zip,
    -- One fake address per real one, so repeat complaints still line up. An
    -- untidy original stays untidy, so address clean-up still has work to do.
    CASE WHEN r.incident_address IS NULL THEN NULL
         WHEN r.incident_address = a.tidy THEN a.fake_address
         ELSE ' ' || lower(replace(a.fake_address, ' ', '  ')) END AS incident_address,
    CASE WHEN r.street_name IS NOT NULL THEN 'SAMPLE STREET' END AS street_name,
    r.city, r.borough, r.community_board,
    round(CAST(r.latitude AS DOUBLE), 2) AS latitude,      -- about 1 km
    round(CAST(r.longitude AS DOUBLE), 2) AS longitude,
    r.status, r.resolution_description, r.open_data_channel_type, r._silver_timestamp
"""
TIDY = "regexp_replace(upper(trim(incident_address)), '[[:space:]]+', ' ', 'g')"


def main(source: str) -> None:
    con = duckdb.connect()
    con.execute(f"ATTACH '{source}' AS city (READ_ONLY)")
    db = "city"

    # Complete days only: the newest day is always partly published.
    con.execute(f"""
        CREATE TABLE pool AS
        SELECT s.*, {TIDY.replace('incident_address', 's.incident_address')} AS tidy,
               i.closure_type, i.resolution_days
        FROM {db}.silver.service_requests s
        JOIN {db}.gold.int_service_requests_cleaned i USING (unique_key)
        JOIN {db}.gold.int_load_completeness d ON d.load_day = CAST(s.created_date AS DATE)
        WHERE d.is_complete_day""")
    con.execute("""
        CREATE TABLE picked AS
        SELECT unique_key FROM pool WHERE hash(unique_key) % 70 = 0
        UNION  -- the last request of each day, which is what marks a day complete
        SELECT max_by(unique_key, created_date) FROM pool GROUP BY CAST(created_date AS DATE)
        UNION  -- every request at 60 busy addresses, for repeat complaints
        SELECT unique_key FROM pool WHERE tidy IN (
            SELECT tidy FROM pool WHERE tidy <> '' GROUP BY 1
            HAVING count(*) BETWEEN 5 AND 8 ORDER BY hash(tidy) LIMIT 60)
        UNION  -- rare values, and closures on both sides of the 30-day limit
        (SELECT unique_key FROM pool
         QUALIFY row_number() OVER (PARTITION BY complaint_type ORDER BY hash(unique_key)) <= 3)
        UNION
        (SELECT unique_key FROM pool
         QUALIFY row_number() OVER (PARTITION BY closure_type ORDER BY hash(unique_key)) <= 20)
        UNION
        (SELECT unique_key FROM pool WHERE resolution_days >= 28
         QUALIFY row_number() OVER (PARTITION BY resolution_days ORDER BY hash(unique_key)) <= 15)
    """)
    con.execute(f"""
        CREATE TABLE rejected AS SELECT * FROM {db}.silver.quarantine
        ORDER BY hash(unique_key) LIMIT 20""")
    con.execute("""
        CREATE TABLE keys AS
        SELECT unique_key, 'S' || lpad(CAST(row_number() OVER (ORDER BY hash(unique_key)) AS VARCHAR),
                                       6, '0') AS fake_key
        FROM (SELECT unique_key FROM picked UNION SELECT unique_key FROM rejected)""")
    con.execute("""
        CREATE TABLE addresses AS
        SELECT tidy, row_number() OVER (ORDER BY hash(tidy)) || ' SAMPLE STREET' AS fake_address
        FROM (SELECT DISTINCT tidy FROM pool JOIN picked USING (unique_key) WHERE tidy IS NOT NULL)""")

    tables = {
        "service_requests": f"""
            SELECT {COLUMNS} FROM pool r JOIN keys k USING (unique_key)
            JOIN picked USING (unique_key) LEFT JOIN addresses a ON a.tidy = r.tidy ORDER BY 1""",
        "quarantine": """
            SELECT k.fake_key AS unique_key, r.* EXCLUDE (unique_key)
            FROM rejected r JOIN keys k USING (unique_key) ORDER BY 1""",
        "data_quality_log": f"SELECT * FROM {db}.silver.data_quality_log ORDER BY run_date, check_name",
        # The agency history is frozen so agency_key is the same in every build.
        # The city has not renamed an agency since the history began, so one
        # made-up former name (DSNY) gives the expired-version logic a row.
        "agency_snapshot": f"""
            SELECT * REPLACE (CASE WHEN agency_abbreviation = 'DSNY' THEN TIMESTAMP '2026-12-10'
                              ELSE dbt_valid_from END AS dbt_valid_from)
            FROM {db}.snapshots.agency_snapshot WHERE dbt_valid_to IS NULL
            UNION ALL BY NAME
            SELECT agency_abbreviation, 'Sample Former Name' AS agency_name,
                   md5('sample-former-name') AS dbt_scd_id, dbt_updated_at, dbt_valid_from,
                   TIMESTAMP '2026-12-10' AS dbt_valid_to
            FROM {db}.snapshots.agency_snapshot
            WHERE agency_abbreviation = 'DSNY' AND dbt_valid_to IS NULL
            ORDER BY agency_abbreviation, dbt_valid_from""",
    }
    SAMPLE.mkdir(exist_ok=True)
    for name, query in tables.items():
        path = SAMPLE / f"{name}.parquet"
        con.execute(f"COPY ({query}) TO '{path}' (FORMAT parquet, COMPRESSION zstd)")
        rows = con.execute(f"SELECT count(*) FROM '{path}'").fetchone()[0]
        print(f"  {name}: {rows:,} rows, {path.stat().st_size:,} bytes")


if __name__ == "__main__":
    main(sys.argv[1])
