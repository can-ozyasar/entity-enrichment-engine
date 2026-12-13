"""Geo-directory (e.g., Overture Maps Places) entity matching in DuckDB.

Matches scored company records against geo-directory place dumps using:
1. Exact country + normalized postcode + inverted token index + Jaccard >= 0.8 (with >=1 4+ char token).
2. Fallback exact token-set match + city substring check when postcodes do not align.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb

from enrichment_engine.utils.patterns import LEGAL_FORM_TOKENS, POSTCODE_PATTERNS

DEFAULT_POSTCODE = r"\b\d{4,5}\b"
EXTRA_STOP_WORDS = ("the", "de", "la", "le", "les", "du", "des", "and", "et", "und")
STOP_WORDS = sorted(set(LEGAL_FORM_TOKENS) | set(EXTRA_STOP_WORDS))


def _postcode_sql() -> str:
    cases = " ".join(f"WHEN '{k}' THEN regexp_extract(upper(address), '{v}', 0)" for k, v in POSTCODE_PATTERNS.items())
    return f"CASE country {cases} ELSE regexp_extract(upper(address), '{DEFAULT_POSTCODE}', 0) END"


def match_places(
    engine_parquet: Path,
    places_glob: str,
    output_dir: Path,
    countries: list[str] | None = None,
    min_score: float = 0.8,
) -> dict:
    """Match companies in ``engine_parquet`` against ``places_glob`` Parquet partitions."""
    output_dir.mkdir(parents=True, exist_ok=True)
    temp_dir = output_dir / "_duckdb_tmp"
    temp_dir.mkdir(exist_ok=True)

    label = "_".join(countries) if countries else "all"
    con = duckdb.connect()
    con.execute(f"SET memory_limit='2500MB'; SET preserve_insertion_order=false; SET temp_directory='{temp_dir}';")

    stop_sql = "[" + ",".join(f"'{w}'" for w in STOP_WORDS) + "]"
    country_filter = f"AND country IN ({','.join(repr(c) for c in countries)})" if countries else ""
    decisions = os.environ.get("TARGET_DECISIONS") or "('wave_1','wave_2','wave_3','hold','site_known','ready_verify')"
    token_expr = (
        "list_filter(string_split(trim(regexp_replace(lower(strip_accents({col})), '[^a-z0-9]+', ' ', 'g')), ' '), "
        f"lambda t: length(t) > 1 AND NOT list_contains({stop_sql}, t))"
    )

    con.execute(
        f"""
        CREATE TABLE firms AS
        SELECT entity_id, country, company_name,
               {token_expr.format(col='company_name')} AS tokens,
               replace(upper({_postcode_sql()}), ' ', '') AS postcode,
               ' ' || trim(regexp_replace(lower(strip_accents(coalesce(address, ''))), '[^a-z0-9]+', ' ', 'g')) || ' ' AS norm_addr
        FROM read_parquet('{engine_parquet}')
        WHERE decision IN {decisions} {country_filter};
        DELETE FROM firms WHERE len(tokens) = 0;

        CREATE TABLE places AS
        SELECT id AS place_id, country, name AS place_name,
               replace(upper(coalesce(postcode, '')), ' ', '') AS postcode,
               trim(regexp_replace(lower(strip_accents(coalesce(city, ''))), '[^a-z0-9]+', ' ', 'g')) AS norm_city,
               {token_expr.format(col='name')} AS tokens,
               websites, phones, emails, category, confidence, brand, socials, lat, lon, category_path, operating_status
        FROM read_parquet('{places_glob}', hive_partitioning=1)
        WHERE name IS NOT NULL AND country IN (SELECT DISTINCT country FROM firms);
        DELETE FROM places WHERE len(tokens) = 0;

        CREATE TABLE ft AS SELECT DISTINCT entity_id, country, postcode, tok FROM (
            SELECT entity_id, country, postcode, unnest(tokens) AS tok FROM firms WHERE postcode <> ''
        ) WHERE length(tok) >= 4;
        CREATE TABLE pt AS SELECT DISTINCT place_id, country, postcode, tok FROM (
            SELECT place_id, country, postcode, unnest(tokens) AS tok FROM places WHERE postcode <> ''
        ) WHERE length(tok) >= 4;

        CREATE TABLE pairs AS
        SELECT DISTINCT ft.entity_id, pt.place_id
        FROM ft JOIN pt ON ft.country = pt.country AND ft.postcode = pt.postcode AND ft.tok = pt.tok;

        CREATE TABLE candidates AS
        SELECT f.entity_id, f.country, f.company_name, p.place_id, p.place_name,
               p.websites, p.phones, p.emails, p.category, p.confidence, p.socials,
               p.lat, p.lon, p.category_path, p.operating_status, p.brand,
               len(list_intersect(f.tokens, p.tokens)) * 1.0 / len(list_distinct(list_concat(f.tokens, p.tokens))) AS score,
               len(list_filter(list_intersect(f.tokens, p.tokens), lambda t: length(t) >= 4)) AS long_shared
        FROM pairs
        JOIN firms f ON pairs.entity_id = f.entity_id
        JOIN places p ON pairs.place_id = p.place_id;
        DELETE FROM candidates WHERE score < {min_score} OR long_shared = 0;

        CREATE TABLE city_fallback AS
        SELECT * EXCLUDE (n) FROM (
            SELECT f.entity_id, f.country, f.company_name, p.place_id, p.place_name,
                   p.websites, p.phones, p.emails, p.category, p.confidence, p.socials,
                   p.lat, p.lon, p.category_path, p.operating_status, p.brand,
                   1.0 AS score, len(f.tokens) AS long_shared, count(*) OVER (PARTITION BY f.entity_id) AS n
            FROM firms f
            JOIN places p ON f.country = p.country AND list_sort(f.tokens) = list_sort(p.tokens)
            WHERE (len(f.tokens) >= 2 OR length(f.tokens[1]) >= 7)
              AND length(p.norm_city) >= 3
              AND strpos(f.norm_addr, ' ' || p.norm_city || ' ') > 0
              AND f.entity_id NOT IN (SELECT entity_id FROM candidates)
        ) WHERE n = 1;

        CREATE TABLE best_matches AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT *,
                   row_number() OVER (PARTITION BY entity_id ORDER BY score DESC, confidence DESC NULLS LAST, place_id) AS rn,
                   count(*) OVER (PARTITION BY entity_id) AS candidate_count,
                   CASE WHEN score = 1 THEN 'exact_name' WHEN score >= 0.8 THEN 'similar_name' ELSE 'relaxed_name' END AS rule
            FROM candidates
        ) WHERE rn = 1
        UNION ALL BY NAME
        SELECT *, 1 AS candidate_count, 'exact_name_city' AS rule FROM city_fallback;

        COPY best_matches TO '{output_dir}/matches_{label}.parquet' (FORMAT parquet, COMPRESSION zstd);
        """
    )

    summary = {
        "target_entities": con.execute("SELECT count(*) FROM firms").fetchone()[0],
        "matched_entities": con.execute("SELECT count(*) FROM best_matches").fetchone()[0],
        "rules": dict(con.execute("SELECT rule, count(*) FROM best_matches GROUP BY 1").fetchall()),
    }
    (output_dir / f"match_summary_{label}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
