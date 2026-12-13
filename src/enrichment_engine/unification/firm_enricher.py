"""Company profile enrichment combining geo-directory metadata and liveness heuristics."""
from __future__ import annotations

from pathlib import Path

import duckdb


def enrich_company_profiles(
    engine_parquet: Path,
    matches_glob: str,
    contacts_parquet: Path,
    output_parquet: Path,
) -> dict:
    """Produce ``enriched_profiles.parquet`` with social links, geo coords, and activity status."""
    con = duckdb.connect()
    con.execute(
        f"""
        CREATE VIEW e AS
        SELECT * FROM read_parquet('{engine_parquet}')
        WHERE decision IN ('wave_1','wave_2','wave_3','hold','site_known','ready_verify');

        CREATE VIEW m AS
        SELECT * FROM read_parquet('{matches_glob}')
        WHERE rule IN ('exact_name', 'exact_name_city');

        CREATE VIEW w AS
        SELECT entity_id,
               list(DISTINCT regexp_replace(regexp_replace(lower(value), '^https?://(www[.])?', ''), '/.*$', '')) AS verified_domains
        FROM read_parquet('{contacts_parquet}')
        WHERE channel_type = 'website' AND confidence = 'strong'
        GROUP BY 1;

        CREATE TABLE enriched AS
        SELECT e.entity_id,
               e.country,
               e.legal_id,
               e.size_class,
               m.category AS place_category,
               m.lat,
               m.lon,
               m.operating_status,
               m.brand,
               coalesce(list_filter(m.socials, lambda x: x LIKE '%facebook.com%')[1], '') AS facebook,
               coalesce(list_filter(m.socials, lambda x: x LIKE '%instagram.com%')[1], '') AS instagram,
               coalesce(list_filter(m.socials, lambda x: x LIKE '%linkedin.com%')[1], '') AS linkedin,
               coalesce(list_filter(m.socials, lambda x: x LIKE '%twitter.com%' OR x LIKE '%x.com%')[1], '') AS twitter,
               m.rule AS match_rule,
               m.confidence AS match_confidence,
               coalesce(
                 len(list_intersect(
                   list_transform(coalesce(m.websites, []::VARCHAR[]), lambda x: regexp_replace(regexp_replace(lower(x), '^https?://(www[.])?', ''), '/.*$', '')),
                   coalesce(w.verified_domains, []::VARCHAR[])
                 )) > 0, false
               ) AS place_website_corroborated,
               CASE
                 WHEN e.priority = 'P4' OR m.operating_status IN ('closed', 'permanently_closed', 'temporarily_closed') THEN 'likely_passive'
                 WHEN m.operating_status = 'open' OR e.size_class IN ('10-49', '50-249', '250+') THEN 'likely_active'
                 ELSE 'uncertain'
               END AS activity_signal
        FROM e
        LEFT JOIN (SELECT DISTINCT ON (entity_id) * FROM m ORDER BY entity_id, confidence DESC) m USING (entity_id)
        LEFT JOIN w USING (entity_id);
        """
    )
    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY enriched TO '{output_parquet}' (FORMAT parquet, COMPRESSION zstd)")

    return {
        "total_profiles": con.execute("SELECT count(*) FROM enriched").fetchone()[0],
        "activity_signals": dict(con.execute("SELECT activity_signal, count(*) FROM enriched GROUP BY 1").fetchall()),
        "corroborated_places": con.execute("SELECT count(*) FROM enriched WHERE place_website_corroborated").fetchone()[0],
    }
