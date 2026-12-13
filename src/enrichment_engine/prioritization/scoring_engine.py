"""Empirical Bayes probability scoring and deterministic K0/K1 routing engine.

K0 (Usability Gate): assigns non-destructive ``blockers`` and ``warnings`` arrays.
K1 (Value & Wave Routing): estimates empirical site discovery probability (``p_web``)
and full-card completion probability (``p_card``) using empirical Bayes shrinkage
toward the global rate (``m = 20``), assigning each entity to an execution wave
without deleting any row.
"""
from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from pathlib import Path

import duckdb

from enrichment_engine.utils.patterns import FREE_EMAIL_DOMAINS, ROLE_EMAIL_LOCALS, phone_kind

# Empirical site discovery rate by country-size bucket from measured pilot runs
PILOT_WEB_RATES: dict[str, float] = {
    "CZ-A": 0.433, "CZ-B": 0.117, "EE-B": 0.050,
    "FR-A": 0.250, "FR-B": 0.200, "FR-C": 0.000,
    "GB-B": 0.059, "NO-A": 0.550, "NO-B": 0.117, "NO-C": 0.467,
}
GROUP_WEB_RATES: dict[str, float] = {"A": 0.411, "B": 0.110, "C": 0.000}
TENDER_WEB_RATE = 0.240
AVG_SECONDS_PER_ENTITY = 18.0
WAVE_1_THRESHOLD = 0.20
WAVE_2_THRESHOLD = 0.10
SHRINKAGE_M = 20

DEFAULT_PROBABILITIES: dict = {
    "definition": "full_card = verified_site + (verified_landline or role_email)",
    "observations": 502,
    "global_rate": 0.185,
    "m": SHRINKAGE_M,
    "cell_rates": {
        "manufacturing-A": 0.34,
        "manufacturing-B": 0.14,
        "manufacturing-C": 0.05,
        "wholesale-A": 0.30,
        "wholesale-B": 0.12,
        "wholesale-C": 0.04,
        "tender-?": 0.22,
    },
    "country_multipliers": {
        "NO": 1.35, "CZ": 1.25, "DE": 1.15, "FR": 0.95, "GB": 0.90,
    },
}


def compute_empirical_probabilities(pilot_dbs: list[Path], output_path: Path | None = None) -> dict:
    """Estimate cell & country completion probabilities via empirical Bayes shrinkage (m=20)."""
    observations: list[tuple[str, str, str, bool]] = []
    role_map = {"producer": "manufacturing", "wholesaler": "wholesale", "tender_winner": "tender"}

    for db_path in pilot_dbs:
        if not db_path.exists():
            continue
        con = sqlite3.connect(db_path)
        verified_sites = {
            k for (k,) in con.execute(
                "SELECT DISTINCT sample_key FROM finding WHERE stage='site' AND field='website' AND status='verified'"
            )
        }
        countries = dict(con.execute("SELECT sample_key, country FROM company"))
        has_contact: dict[str, bool] = defaultdict(bool)
        for key, field, val in con.execute(
            "SELECT sample_key, field, value FROM finding WHERE stage='site' AND status='verified' AND field IN ('phone','email')"
        ):
            if field == "email" or phone_kind(val, countries.get(key, "")) == "landline":
                has_contact[key] = True

        for key, country, role, tier in con.execute("SELECT sample_key, country, role, tier FROM company"):
            group = "?" if role == "tender_winner" else tier if tier in ("A", "B", "C") else "?"
            observations.append((country, role_map.get(role, role), group, key in verified_sites and has_contact[key]))
        con.close()

    if not observations:
        result = dict(DEFAULT_PROBABILITIES)
        if output_path:
            output_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
        return result

    total = len(observations)
    hits = sum(1 for row in observations if row[3])
    global_rate = hits / total
    cell_counts: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    country_counts: dict[str, list[int]] = defaultdict(lambda: [0, 0])

    for country, role, group, ok in observations:
        cell_counts[f"{role}-{group}"][0] += int(ok)
        cell_counts[f"{role}-{group}"][1] += 1
        country_counts[country][0] += int(ok)
        country_counts[country][1] += 1

    cell_rates = {k: round((a + SHRINKAGE_M * global_rate) / (b + SHRINKAGE_M), 4) for k, (a, b) in cell_counts.items()}
    country_mult = {
        k: round(((a + SHRINKAGE_M * global_rate) / (b + SHRINKAGE_M)) / global_rate, 3)
        for k, (a, b) in country_counts.items()
    }
    result = {
        "definition": "full_card = verified_site + (verified_landline or role_email)",
        "observations": total,
        "hits": hits,
        "global_rate": round(global_rate, 4),
        "m": SHRINKAGE_M,
        "cell_rates": cell_rates,
        "country_multipliers": country_mult,
    }
    if output_path:
        output_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def _sql_str_list(items: list[str]) -> str:
    return "[" + ",".join("'" + s.replace("'", "''") + "'" for s in items) + "]"


def _sql_map(mapping: dict[str, float]) -> str:
    return "MAP {" + ", ".join(f"'{k}': {v}" for k, v in mapping.items()) + "}"


def run_scoring_engine(
    queue_parquet: Path,
    output_parquet: Path,
    summary_json: Path | None = None,
    probabilities: dict | None = None,
) -> dict:
    """Run K0 usability gates and K1 wave routing on ``queue_parquet`` without dropping rows."""
    probs = probabilities or DEFAULT_PROBABILITIES
    role_locals_sql = _sql_str_list(sorted(ROLE_EMAIL_LOCALS))
    free_domains_sql = _sql_str_list(sorted(FREE_EMAIL_DOMAINS))
    pilot_web_map = _sql_map(PILOT_WEB_RATES)
    pilot_keys_map = _sql_map({k: 1 for k in PILOT_WEB_RATES})
    group_web_map = _sql_map(GROUP_WEB_RATES)
    cell_map = _sql_map(probs["cell_rates"])
    country_map = _sql_map(probs["country_multipliers"])
    global_rate = probs["global_rate"]

    sql = f"""
    WITH base AS (
      SELECT *,
        regexp_matches(coalesce(legal_id, ''), '[0-9].*[0-9].*[0-9].*[0-9].*[0-9]')
          AND NOT regexp_matches(entity_id, '^[A-Z]{{2}}:[a-z0-9]*[a-z][a-z0-9]*:')
          AND NOT regexp_matches(lower(entity_id), '^[a-z]{{2}}:prtr') AS has_real_register_id,
        coalesce(email_reg, '') <> ''
          AND list_contains({role_locals_sql}, lower(split_part(email_reg, '@', 1)))
          AND NOT list_contains({free_domains_sql}, lower(split_part(email_reg, '@', 2))) AS role_email,
        CASE
          WHEN priority = 'P1' OR size_tier = 'A' THEN 'A'
          WHEN priority = 'P4' OR size_tier = 'C' THEN 'C'
          WHEN priority IN ('P2', 'P3') OR size_tier = 'B' THEN 'B'
          ELSE '?'
        END AS size_group
      FROM read_parquet('{queue_parquet}')
    ),
    gated AS (
      SELECT *,
        list_filter([
          CASE WHEN NOT in_scope THEN 'out_of_scope' END,
          CASE WHEN name_empty THEN 'missing_name' END,
          CASE WHEN address_empty THEN 'missing_address' END,
          CASE WHEN NOT has_real_register_id THEN 'missing_register_id' END
        ], lambda x: x IS NOT NULL) AS blockers,
        list_filter([
          CASE WHEN country = 'LV' OR NOT regexp_matches(coalesce(address, ''), '[0-9]') THEN 'weak_address' END,
          CASE WHEN coalesce(email_reg, '') <> '' AND NOT role_email THEN 'possible_personal_email' END,
          CASE WHEN code_scheme = 'cpv' THEN 'cpv_activity_only' END,
          CASE WHEN priority = 'P4' THEN 'dormant_or_zero_employees' END
        ], lambda x: x IS NOT NULL) AS warnings
      FROM base
    ),
    prob_web AS (
      SELECT *,
        len(blockers) = 0 AS usable,
        coalesce(
          map_extract({pilot_web_map}, country || '-' || size_group)[1],
          map_extract({group_web_map}, size_group)[1]
        ) AS p_web,
        CASE
          WHEN map_contains({pilot_keys_map}, country || '-' || size_group) THEN 'pilot_country_group'
          WHEN role IN ('tender', 'facility') OR priority = 'P0' THEN 'assumed_group_A'
          WHEN size_group IN ('A', 'B', 'C') THEN 'pilot_group'
          ELSE 'none'
        END AS p_source
      FROM gated
    ),
    scored AS (
      SELECT * REPLACE (
          CASE
            WHEN coalesce(website_reg, '') <> '' THEN 1.0
            WHEN role = 'tender' THEN {TENDER_WEB_RATE}
            WHEN p_source = 'assumed_group_A' THEN {GROUP_WEB_RATES['A']}
            ELSE p_web
          END AS p_web,
          CASE
            WHEN coalesce(website_reg, '') <> '' THEN 'registry_website'
            WHEN role = 'tender' THEN 'pilot_e2e_tender'
            ELSE p_source
          END AS p_source
        ),
        least(0.95, coalesce(map_extract({cell_map}, role || '-' || size_group)[1], {global_rate})
                    * coalesce(map_extract({country_map}, country)[1], 1.0)) AS p_card
      FROM prob_web
    )
    SELECT *,
      CASE
        WHEN list_contains(blockers, 'out_of_scope') OR list_contains(blockers, 'missing_name') THEN 'unusable'
        WHEN list_contains(blockers, 'missing_register_id') THEN 'link_to_register_first'
        WHEN list_contains(blockers, 'missing_address') THEN 'unusable'
        WHEN sector IS NULL THEN 'out_of_sector'
        WHEN coalesce(website_reg, '') <> '' AND (role_email OR coalesce(phone_reg, '') <> '') THEN 'ready_verify'
        WHEN coalesce(website_reg, '') <> '' THEN 'site_known'
        WHEN priority = 'P4' THEN 'hold'
        WHEN p_card >= {WAVE_1_THRESHOLD} THEN 'wave_1'
        WHEN p_card >= {WAVE_2_THRESHOLD} THEN 'wave_2'
        ELSE 'wave_3'
      END AS decision,
      round(CASE WHEN p_web > 0 THEN {AVG_SECONDS_PER_ENTITY} / p_web END, 1) AS est_seconds_per_site
    FROM scored
    """

    con = duckdb.connect()
    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"CREATE TABLE scored AS {sql}")
    con.execute(f"COPY scored TO '{output_parquet}' (FORMAT parquet, COMPRESSION zstd)")

    total = con.execute("SELECT count(*) FROM scored").fetchone()[0]
    in_count = con.execute(f"SELECT count(*) FROM read_parquet('{queue_parquet}')").fetchone()[0]
    assert total == in_count, f"Row count mismatch: {total} != {in_count}"

    summary = {
        "total_rows": total,
        "usable_rows": con.execute("SELECT count(*) FROM scored WHERE usable").fetchone()[0],
        "decisions": dict(con.execute("SELECT decision, count(*) FROM scored GROUP BY 1 ORDER BY 2 DESC").fetchall()),
        "blockers": dict(con.execute("SELECT b, count(*) FROM (SELECT unnest(blockers) b FROM scored) GROUP BY 1 ORDER BY 2 DESC").fetchall()),
        "warnings": dict(con.execute("SELECT w, count(*) FROM (SELECT unnest(warnings) w FROM scored) GROUP BY 1 ORDER BY 2 DESC").fetchall()),
    }
    if summary_json:
        summary_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
