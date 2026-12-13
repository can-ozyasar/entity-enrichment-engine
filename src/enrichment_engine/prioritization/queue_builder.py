"""DuckDB priority queue builder over multi-country business registers, tenders, and facilities.

Deduplicates millions of raw NACE/SIC/CPV rows into one canonical record per company
(``entity_id = country:normalized_legal_id``) without discarding out-of-scope rows.
Links official procurement awards and industrial facility registers as liveness proofs
(including France 14-digit SIRET -> 9-digit SIREN prefix matching).
"""
from __future__ import annotations

import json
import time
from collections.abc import Iterable
from pathlib import Path

import duckdb

ALLOWED_COUNTRIES: tuple[str, ...] = (
    "AL", "AD", "AT", "BA", "BE", "BG", "CH", "CY", "CZ", "DE", "DK", "EE", "ES",
    "FI", "FR", "GB", "GR", "HR", "HU", "IE", "IS", "IT", "LI", "LT", "LU", "LV",
    "MC", "MD", "ME", "MK", "MT", "NL", "NO", "PL", "PT", "RO", "RS", "SE", "SI",
    "SK", "SM", "UA", "VA", "XK", "US", "CA", "AU",
)

CSV_OPTIONS = (
    "header=true, delim=',', quote='\"', escape='\"', "
    "all_varchar=true, union_by_name=true, strict_mode=false"
)


def _sql_list(values: Iterable[str]) -> str:
    return "[" + ",".join("'" + str(v).replace("'", "''") + "'" for v in values) + "]"


def _norm_key_expr(col: str) -> str:
    """Strip country prefix and punctuation, lowercase."""
    return (
        f"lower(regexp_replace(regexp_replace(coalesce({col},''), "
        f"'^[a-z0-9]{{2}}:', '', 'i'), '[^a-zA-Z0-9]', '', 'g'))"
    )


def _country_norm_expr(col: str) -> str:
    return f"CASE upper(coalesce({col},'')) WHEN 'UK' THEN 'GB' WHEN 'EL' THEN 'GR' ELSE upper(coalesce({col},'')) END"


def build_priority_queue(
    registry_csvs: list[Path],
    proof_csvs: list[Path],
    output_dir: Path,
    memory_limit: str = "4GB",
) -> dict:
    """Build ``queue.parquet`` and ``queue_summary.json`` inside ``output_dir``."""
    output_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = output_dir / "_duckdb_tmp"
    temp_dir.mkdir(exist_ok=True)

    t0 = time.monotonic()
    con = duckdb.connect()
    con.execute(f"SET threads=4; SET memory_limit='{memory_limit}'; SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{temp_dir}';")

    allowed_sql = ",".join(f"'{c}'" for c in ALLOWED_COUNTRIES)

    con.execute(
        """
        CREATE TABLE core_entities (
            entity_id VARCHAR, country VARCHAR, normalized_id VARCHAR, company_name VARCHAR,
            address VARCHAR, role VARCHAR, activity_code VARCHAR, code_scheme VARCHAR,
            code_count INTEGER, size_class VARCHAR, website_reg VARCHAR, email_reg VARCHAR,
            phone_reg VARCHAR, sector VARCHAR, source VARCHAR
        )
        """
    )

    if registry_csvs:
        reg_files = _sql_list(str(p) for p in registry_csvs)
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv({reg_files}, {CSV_OPTIONS})").fetchall()}
        size_col = '"size_class"' if "size_class" in cols else "''"
        source_col = '"source"' if "source" in cols else "'registry'"
        con.execute(
            f"""
            INSERT INTO core_entities
            WITH src AS (
                SELECT {_country_norm_expr('country')} AS country,
                       legal_id,
                       company_name,
                       address,
                       activity_code,
                       activity_scheme,
                       {size_col} AS size_class,
                       website,
                       email,
                       coalesce(nullif(company_phone, ''), nullif(mobile_phone, ''), '') AS phone,
                       sector,
                       {source_col} AS source,
                       TRY_CAST(left(replace(coalesce(activity_code, ''), '.', ''), 2) AS INTEGER) AS div2
                FROM read_csv({reg_files}, {CSV_OPTIONS})
            ),
            ranked AS (
                SELECT *,
                       CASE
                           WHEN div2 BETWEEN 10 AND 33 THEN 1
                           WHEN div2 = 46 THEN 2
                           WHEN div2 BETWEEN 1 AND 9 THEN 3
                           WHEN div2 BETWEEN 41 AND 43 THEN 4
                           WHEN div2 IN (45, 47) THEN 5
                           ELSE 6
                       END AS rank_,
                       count(*) OVER (PARTITION BY country, legal_id) AS n_codes,
                       row_number() OVER (
                           PARTITION BY country, legal_id
                           ORDER BY CASE WHEN div2 BETWEEN 10 AND 33 THEN 1 WHEN div2 = 46 THEN 2 ELSE 9 END, activity_code
                       ) AS seq
                FROM src
            )
            SELECT country || ':' || {_norm_key_expr('legal_id')},
                   country,
                   {_norm_key_expr('legal_id')},
                   company_name,
                   address,
                   CASE rank_ WHEN 1 THEN 'manufacturing' ELSE 'wholesale' END,
                   activity_code,
                   activity_scheme,
                   n_codes::INTEGER,
                   nullif(size_class, ''),
                   nullif(website, ''),
                   nullif(email, ''),
                   nullif(phone, ''),
                   nullif(sector, ''),
                   source
            FROM ranked
            WHERE seq = 1 AND rank_ IN (1, 2)
            """
        )

    con.execute(
        """
        CREATE TABLE liveness_proofs (
            country VARCHAR, normalized_id VARCHAR, proof_label VARCHAR,
            company_name VARCHAR, address VARCHAR, activity_code VARCHAR,
            code_scheme VARCHAR, source VARCHAR, legal_id VARCHAR, is_flat_id BOOLEAN
        )
        """
    )
    if proof_csvs:
        proof_files = _sql_list(str(p) for p in proof_csvs)
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_csv({proof_files}, {CSV_OPTIONS})").fetchall()}
        source_col = '"source"' if "source" in cols else "'tender'"
        con.execute(
            f"""
            INSERT INTO liveness_proofs
            SELECT {_country_norm_expr('country')},
                   {_norm_key_expr('legal_id')},
                   'tender:' || {source_col},
                   company_name,
                   address,
                   activity_code,
                   activity_scheme,
                   {source_col},
                   legal_id,
                   length(coalesce(legal_id, '')) > 0 AND coalesce(legal_id, '') NOT LIKE '%prtr%'
            FROM read_csv({proof_files}, {CSV_OPTIONS})
            """
        )

    con.execute(
        """
        CREATE TABLE matched_proofs AS
        SELECT c.entity_id,
               list_sort(list_distinct(list(p.proof_label))) AS liveness_proofs
        FROM core_entities c
        JOIN liveness_proofs p
          ON p.is_flat_id
         AND p.country = c.country
         AND (
             p.normalized_id = c.normalized_id
             OR (c.country = 'FR' AND length(p.normalized_id) = 14 AND left(p.normalized_id, 9) = c.normalized_id)
         )
        GROUP BY 1
        """
    )

    con.execute(
        """
        CREATE TABLE queue AS
        SELECT c.entity_id,
               c.country,
               c.normalized_id AS legal_id,
               c.company_name,
               c.address,
               c.role,
               c.activity_code,
               c.code_scheme,
               c.code_count,
               coalesce(c.size_class, '') AS size_class,
               CASE
                   WHEN c.size_class IN ('10-49', '50-249', '250+') THEN 'A'
                   WHEN c.size_class = '1-9' THEN 'B'
                   WHEN c.size_class = '0' THEN 'C'
                   ELSE 'U'
               END AS size_tier,
               coalesce(m.liveness_proofs, []::VARCHAR[]) AS liveness_proofs,
               c.website_reg,
               c.email_reg,
               c.phone_reg,
               c.sector,
               c.source
        FROM core_entities c
        LEFT JOIN matched_proofs m USING (entity_id)
        UNION ALL
        SELECT p.country || ':' || p.normalized_id AS entity_id,
               p.country,
               p.normalized_id AS legal_id,
               any_value(p.company_name) AS company_name,
               any_value(p.address) AS address,
               'tender' AS role,
               any_value(p.activity_code) AS activity_code,
               any_value(p.code_scheme) AS code_scheme,
               count(*)::INTEGER AS code_count,
               '' AS size_class,
               'U' AS size_tier,
               list_sort(list_distinct(list(p.proof_label))) AS liveness_proofs,
               NULL::VARCHAR AS website_reg,
               NULL::VARCHAR AS email_reg,
               NULL::VARCHAR AS phone_reg,
               max(p.source) AS sector,
               any_value(p.source) AS source
        FROM liveness_proofs p
        WHERE NOT EXISTS (
            SELECT 1 FROM core_entities c
            WHERE c.country = p.country
              AND (p.normalized_id = c.normalized_id OR (c.country = 'FR' AND length(p.normalized_id) = 14 AND left(p.normalized_id, 9) = c.normalized_id))
        )
        GROUP BY 1, 2, 3
        """
    )

    con.execute(
        f"""
        CREATE TABLE prioritized_queue AS
        SELECT *,
               CASE
                   WHEN NOT (country IN ({allowed_sql})) THEN 'X'
                   WHEN len(liveness_proofs) > 0 THEN 'P0'
                   WHEN size_tier = 'A' THEN 'P1'
                   WHEN size_tier = 'B' THEN 'P2'
                   WHEN size_tier = 'U' THEN 'P3'
                   WHEN size_tier = 'C' THEN 'P4'
                   ELSE 'P3'
               END AS priority,
               length(trim(coalesce(company_name, ''))) < 2 AS name_empty,
               trim(coalesce(address, '')) = '' AS address_empty,
               coalesce(website_reg, '') <> '' AS has_registry_website,
               country IN ({allowed_sql}) AS in_scope
        FROM queue
        """
    )

    queue_path = output_dir / "queue.parquet"
    con.execute(f"COPY prioritized_queue TO '{queue_path}' (FORMAT parquet, COMPRESSION zstd)")

    summary = {
        "total_entities": con.execute("SELECT count(*) FROM prioritized_queue").fetchone()[0],
        "priority_counts": dict(con.execute("SELECT priority, count(*) FROM prioritized_queue GROUP BY 1 ORDER BY 1").fetchall()),
        "role_counts": dict(con.execute("SELECT role, count(*) FROM prioritized_queue GROUP BY 1 ORDER BY 2 DESC").fetchall()),
        "elapsed_seconds": round(time.monotonic() - t0, 3),
    }
    (output_dir / "queue_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
