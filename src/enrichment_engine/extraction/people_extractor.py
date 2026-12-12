"""Privacy-isolated decision-maker contact extractor.

Extracts named individuals, titles, role classifications, and direct channels from
verified company websites into an isolated ``people.parquet`` dataset tagged with
``is_personal_data = True`` so general B2B pipelines remain strictly decoupled.
"""
from __future__ import annotations

import re
import sqlite3
from pathlib import Path

import duckdb
import pandas as pd

from enrichment_engine.utils.patterns import normalize_e164

CORP_WORDS_RE = re.compile(
    r"\b(soci[eé]t[eé]|spole[cč]nost|group|groupe|gmbh|s\.?r\.?o|s\.?a\.?r\.?l|sas|ltd|limited|"
    r"company|team|service|services|equipe|équipe|contact|support|sales|vente|ventes|commercial|"
    r"technique|atelier|usine|magasin|showroom|accueil|reception|office|bureau|departement|"
    r"department|agence|agency|direction|management|oy|ab|as|a/s|plc|inc|llc|bv|nv|spa|srl|"
    r"kft|zrt|sia|uab|oü|ou)\b",
    re.I,
)
NAV_OR_ADDR_RE = re.compile(
    r"\b(unit|road|rd|street|lane|avenue|rue|strasse|stra[ßs]e|platz|way|house|floor|suite|"
    r"united kingdom|whatsapp|mentions|l[eé]gales|impressum|datenschutz|cookies?|privacy|"
    r"policy|newsletter|login|cart|panier|menu|home|about|contact us|read more|learn more|"
    r"click|download|follow|facebook|linkedin|instagram|twitter|youtube)\b",
    re.I,
)
HONORIFIC_RE = re.compile(
    r"^(ing\.|mgr\.|dr\.|bc\.|mudr\.|judr\.|phdr\.|rndr\.|m\.|mme|mr\.?|mrs\.?|ms\.?|herr|frau|dipl\.-?ing\.?)\s+",
    re.I,
)
NAME_PARTICLES = frozenset({"de", "du", "van", "von", "der", "la", "le", "di", "da"})


def clean_person_name(raw_name: str) -> tuple[str, str]:
    """Validate and normalize a person's full name; return ``(cleaned_name, rejection_reason)``."""
    name = (raw_name or "").strip()
    while HONORIFIC_RE.match(name):
        name = HONORIFIC_RE.sub("", name, count=1)

    tokens = name.split()
    if not 2 <= len(tokens) <= 5:
        return name, "token_count"
    if NAV_OR_ADDR_RE.search(name):
        return name, "address_or_menu"
    if re.search(r"\d|@|/", name):
        return name, "digits_or_symbols"
    if CORP_WORDS_RE.search(name):
        return name, "corporate_keyword"
    if not all(tok[0].isalpha() and (tok[0].isupper() or tok.lower() in NAME_PARTICLES) for tok in tokens):
        return name, "name_casing"
    return name, ""


def extract_people_table(site_db: Path, output_dir: Path) -> dict:
    """Filter extracted person records from ``site_db`` into ``people.parquet`` and ``rejected_people.parquet``."""
    con = sqlite3.connect(f"file:{site_db}?mode=ro", uri=True, timeout=30)
    countries = dict(con.execute("SELECT sample_key, country FROM company"))
    people: dict[tuple[str, str], dict] = {}

    for eid, name, status, score, extra, url, quote in con.execute(
        "SELECT sample_key, value, status, score, extra, source_url, quote "
        "FROM finding WHERE stage='site' AND field='person'"
    ):
        role_class, _, title = (extra or "").partition("|")
        people[(eid, name)] = dict(
            entity_id=eid,
            country=countries.get(eid, ""),
            raw_name=name,
            role_class=role_class,
            title=title.strip()[:100],
            source_url=url or "",
            quote=(quote or "")[:200],
            confidence="strong" if status == "verified" and (score or 0) >= 3 else "medium",
            email="",
            phone="",
        )

    for eid, field, val, person_name in con.execute(
        "SELECT sample_key, field, value, extra FROM finding WHERE stage='site' AND field IN ('person_email','person_phone')"
    ):
        rec = people.get((eid, person_name))
        if not rec:
            continue
        if field == "person_email" and not rec["email"]:
            rec["email"] = val.lower()
        elif field == "person_phone" and not rec["phone"]:
            e164 = normalize_e164(val, rec["country"])
            if e164:
                rec["phone"] = e164
    con.close()

    kept, rejected = [], []
    for rec in people.values():
        cleaned, reason = clean_person_name(rec["raw_name"])
        if not reason and len(rec["title"]) > 100:
            reason = "title_too_long"
        rec["full_name"] = cleaned
        rec["is_personal_data"] = True
        if reason:
            rejected.append({**rec, "rejection_reason": reason})
        else:
            row = {k: v for k, v in rec.items() if k != "raw_name"}
            kept.append(row)

    output_dir.mkdir(parents=True, exist_ok=True)
    kept_df = pd.DataFrame(kept)
    rej_df = pd.DataFrame(rejected)
    if not kept_df.empty:
        duckdb.from_df(kept_df).write_parquet(str(output_dir / "people.parquet"))
    if not rej_df.empty:
        duckdb.from_df(rej_df).write_parquet(str(output_dir / "rejected_people.parquet"))

    return {
        "raw_records": len(people),
        "kept": len(kept),
        "rejected": len(rejected),
        "unique_entities": int(kept_df.entity_id.nunique()) if not kept_df.empty else 0,
    }
