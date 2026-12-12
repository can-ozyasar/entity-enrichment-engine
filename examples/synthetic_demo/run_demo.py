"""End-to-end runnable demo on synthetic European company & tender fixtures."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from enrichment_engine.extraction.people_extractor import extract_people_table
from enrichment_engine.packaging.delivery_packager import export_delivery_bundle
from enrichment_engine.prioritization.queue_builder import build_priority_queue
from enrichment_engine.prioritization.scoring_engine import run_scoring_engine
from enrichment_engine.quality.tax_phone_guard import audit_and_retract
from enrichment_engine.unification.contact_merger import merge_contacts


def _create_synthetic_site_db(db_path: Path) -> None:
    con = sqlite3.connect(db_path)
    con.executescript(
        """
        CREATE TABLE company (sample_key TEXT, country TEXT);
        CREATE TABLE finding (sample_key TEXT, stage TEXT, field TEXT, value TEXT, status TEXT, score INTEGER, extra TEXT, source_url TEXT, quote TEXT);
        INSERT INTO company VALUES ('FR:412345678', 'FR'), ('NO:987654321', 'NO'), ('DE:hrb10022', 'DE');
        INSERT INTO finding VALUES
          ('FR:412345678', 'site', 'website', 'https://atelier-lumiere.example', 'verified', 5, '', 'https://atelier-lumiere.example/mentions', 'SIREN 412 345 678'),
          ('FR:412345678', 'site', 'email', 'contact@atelier-lumiere.example', 'verified', 5, 'general', 'https://atelier-lumiere.example/contact', 'contact@atelier-lumiere.example'),
          ('FR:412345678', 'site', 'phone', '+33 4 72 00 11 22', 'verified', 5, 'general', 'https://atelier-lumiere.example/contact', 'Tel: +33 4 72 00 11 22'),
          ('FR:412345678', 'site', 'phone', '+33 4 12 34 56 78', 'verified', 5, 'general', 'https://atelier-lumiere.example/mentions', 'N° TVA: FR00 412345678'),
          ('FR:412345678', 'site', 'person', 'Claire Laurent', 'verified', 5, 'sales|Export Director', 'https://atelier-lumiere.example/team', 'Claire Laurent - Export Director'),
          ('FR:412345678', 'site', 'person_email', 'c.laurent@atelier-lumiere.example', 'verified', 5, 'Claire Laurent', 'https://atelier-lumiere.example/team', 'c.laurent@atelier-lumiere.example');
        """
    )
    con.commit()
    con.close()


def main() -> None:
    demo_dir = Path(__file__).resolve().parent
    out_dir = demo_dir / "outputs"
    out_dir.mkdir(exist_ok=True)

    q_summary = build_priority_queue(
        [demo_dir / "registry_sample.csv"],
        [demo_dir / "tender_sample.csv"],
        out_dir,
    )
    print("1. Priority Queue:", q_summary)

    s_summary = run_scoring_engine(
        out_dir / "queue.parquet",
        out_dir / "engine.parquet",
        out_dir / "scoring_summary.json",
    )
    print("2. Scoring Decisions:", s_summary["decisions"])

    site_db = out_dir / "synthetic_site.db"
    _create_synthetic_site_db(site_db)
    u_summary = merge_contacts(out_dir / "engine.parquet", [site_db], out_dir / "unified")
    print("3. Contact Unification:", u_summary)

    r_summary = audit_and_retract(out_dir / "unified" / "contacts.parquet", out_dir / "quality")
    print("4. Phone Context Audit:", r_summary)

    p_summary = extract_people_table(site_db, out_dir / "unified")
    print("5. Privacy-Isolated People:", p_summary)

    bundle = export_delivery_bundle(
        {
            "entities": out_dir / "engine.parquet",
            "contacts": out_dir / "unified" / "contacts.parquet",
            "people": out_dir / "unified" / "people.parquet",
        },
        out_dir,
        bundle_name="synthetic_release",
    )
    print("6. Delivery Bundle:", bundle)


if __name__ == "__main__":
    main()
