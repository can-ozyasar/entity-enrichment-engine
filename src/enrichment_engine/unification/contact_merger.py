"""Multi-source contact unification with confidence tiers, collision detection, and sibling-brand rules.

Combines registry contacts, tender notices, page-verified website extractions (SQLite),
and matched geo-directory records into a single deduplicated ``contacts.parquet`` table.
Rejected/dropped values are never silently lost—they are written to ``dropped_contacts.parquet``
with explicit drop reasons.
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import pandas as pd

from enrichment_engine.utils.patterns import (
    GENERIC_NAME_TOKENS,
    is_free_mail,
    is_role_email,
    name_tokens,
    normalize_e164,
    phone_kind,
)

SIBLING_MAX_FIRMS = 12
SIBLING_TOKEN_MAX = 200
SHARED_THRESHOLD = 3
TARGET_DECISIONS = ("wave_1", "wave_2", "wave_3", "hold", "site_known", "ready_verify")


def extract_domain(url: str) -> str:
    parsed = urlparse(url if "//" in url else "https://" + url)
    return parsed.netloc.lower().removeprefix("www.")


def email_subtype(email: str) -> str:
    if is_free_mail(email):
        return "freemail"
    return "role" if is_role_email(email) else "possible_personal"


def _collect_registry_rows(firms: pd.DataFrame, dropped: list[dict]) -> list[dict]:
    rows: list[dict] = []
    for r in firms.itertuples():
        if r.website_reg:
            rows.append(
                dict(
                    entity_id=r.entity_id, source="registry", channel_type="website",
                    value=r.website_reg.lower(), subtype="", scope="general",
                    confidence="strong", evidence_url="", quote="", proof_type="",
                )
            )
        if r.phone_reg:
            e164 = normalize_e164(r.phone_reg, r.country)
            if not e164:
                dropped.append(dict(entity_id=r.entity_id, source="registry", channel_type="phone", value=r.phone_reg, reason="invalid_phone", evidence=""))
            else:
                rows.append(
                    dict(
                        entity_id=r.entity_id, source="registry", channel_type="phone",
                        value=e164, subtype=phone_kind(e164, r.country), scope="general",
                        confidence="strong", evidence_url="", quote="", proof_type="",
                    )
                )
        if r.email_reg and "@" in r.email_reg:
            e = r.email_reg.strip().lower()
            rows.append(
                dict(
                    entity_id=r.entity_id, source="registry", channel_type="email",
                    value=e, subtype=email_subtype(e),
                    scope="general" if r.role_email else "personal_work",
                    confidence="strong" if r.role_email else "medium",
                    evidence_url="", quote="", proof_type="",
                )
            )
    return rows


def _collect_site_rows(db_path: Path, countries: dict[str, str], dropped: list[dict]) -> tuple[list[dict], dict[str, set], dict[str, set]]:
    con = sqlite3.connect(db_path)
    site_scores = dict(con.execute("SELECT sample_key, score FROM finding WHERE stage='site' AND field='website'"))
    verified_domains: dict[str, set] = defaultdict(set)
    conflicting_domains: dict[str, set] = defaultdict(set)
    for k, val in con.execute("SELECT sample_key, value FROM finding WHERE stage='site' AND field='website' AND score >= 3"):
        verified_domains[k].add(extract_domain(val))
    for k, val in con.execute("SELECT sample_key, value FROM finding WHERE stage='site' AND field='website' AND score = 0"):
        conflicting_domains[k].add(extract_domain(val))

    rows: list[dict] = []
    for k, field, val, status, url, quote, extra in con.execute(
        "SELECT sample_key, field, value, status, source_url, quote, extra "
        "FROM finding WHERE stage='site' AND field IN ('website','phone','email') AND status IN ('verified','probable')"
    ):
        if k not in countries:
            continue
        has_proof = (site_scores.get(k) or 0) >= 3
        confidence = "strong" if has_proof and status == "verified" else "medium"
        if field == "website":
            rows.append(dict(entity_id=k, source="site", channel_type="website", value=val.lower(), subtype="", scope="general", confidence=confidence, evidence_url=url or "", quote=quote or "", proof_type=""))
        elif field == "phone":
            e164 = normalize_e164(val, countries[k])
            if not e164:
                dropped.append(dict(entity_id=k, source="site", channel_type="phone", value=val, reason="invalid_phone", evidence=url or ""))
            else:
                rows.append(dict(entity_id=k, source="site", channel_type="phone", value=e164, subtype=phone_kind(e164, countries[k]), scope=extra or "general", confidence=confidence, evidence_url=url or "", quote=quote or "", proof_type=""))
        else:
            rows.append(dict(entity_id=k, source="site", channel_type="email", value=val.lower(), subtype=email_subtype(val), scope=extra or "general", confidence=confidence, evidence_url=url or "", quote=quote or "", proof_type=""))
    con.close()
    return rows, verified_domains, conflicting_domains


def _collect_places_rows(
    places_parquet: Path,
    countries: dict[str, str],
    verified_domains: dict[str, set],
    conflicting_domains: dict[str, set],
    dropped: list[dict],
) -> list[dict]:
    if not places_parquet.exists():
        return []
    records = duckdb.sql(
        f"SELECT entity_id, country, place_id, place_name, rule, score, candidate_count, websites, phones, emails FROM read_parquet('{places_parquet}')"
    ).fetchall()
    rows: list[dict] = []
    for entity_id, country, place_id, place_name, rule, score, cand_count, websites, phones, emails in records:
        if entity_id not in countries:
            continue
        domains = {extract_domain(w) for w in (websites or [])}
        if domains & conflicting_domains.get(entity_id, set()):
            for val in [*(websites or []), *(phones or []), *(emails or [])]:
                ctype = "website" if val in (websites or []) else "phone" if val in (phones or []) else "email"
                dropped.append(dict(entity_id=entity_id, source="places", channel_type=ctype, value=val, reason="site_contradicts_company", evidence=f"places:{place_id}"))
            continue
        confidence = "strong" if domains & verified_domains.get(entity_id, set()) else "medium"
        quote = f"places:{rule} score={score:.2f} candidates={cand_count} name={place_name}"
        base = dict(entity_id=entity_id, source="places", scope="general", evidence_url=f"places:{place_id}", quote=quote, proof_type="")
        for w in websites or []:
            rows.append(dict(base, channel_type="website", value=w.lower(), subtype="", confidence=confidence))
        for p in phones or []:
            e164 = normalize_e164(p, country)
            if e164:
                rows.append(dict(base, channel_type="phone", value=e164, subtype=phone_kind(e164, country), confidence=confidence))
            else:
                dropped.append(dict(entity_id=entity_id, source="places", channel_type="phone", value=p, reason="invalid_phone", evidence=f"places:{place_id}"))
        for e in emails or []:
            if "@" in e:
                norm_e = e.strip().lower()
                sub = email_subtype(norm_e)
                rows.append(dict(base, channel_type="email", value=norm_e, subtype=sub, confidence=confidence, scope="personal_work" if sub == "possible_personal" else "general"))
    return rows


def merge_contacts(
    engine_parquet: Path,
    site_dbs: list[Path],
    output_dir: Path,
    places_parquet: Path | None = None,
) -> dict:
    """Merge all contact sources, apply shared-value & sibling-brand rules, and emit Parquet + JSON."""
    output_dir.mkdir(parents=True, exist_ok=True)
    firms = duckdb.sql(
        f"""
        SELECT entity_id, country, decision, company_name,
               coalesce(website_reg, '') AS website_reg,
               coalesce(phone_reg, '') AS phone_reg,
               coalesce(email_reg, '') AS email_reg,
               coalesce(role_email, false) AS role_email
        FROM read_parquet('{engine_parquet}')
        WHERE decision IN {TARGET_DECISIONS}
        """
    ).df()

    countries = dict(zip(firms.entity_id, firms.country, strict=True))
    decisions = dict(zip(firms.entity_id, firms.decision, strict=True))
    dropped: list[dict] = []

    rows = _collect_registry_rows(firms, dropped)
    verified_domains: dict[str, set] = defaultdict(set)
    conflicting_domains: dict[str, set] = defaultdict(set)
    for db_path in site_dbs:
        if db_path.exists():
            s_rows, v_doms, c_doms = _collect_site_rows(db_path, countries, dropped)
            rows.extend(s_rows)
            for k, doms in v_doms.items():
                verified_domains[k] |= doms
            for k, doms in c_doms.items():
                conflicting_domains[k] |= doms

    if places_parquet:
        rows.extend(_collect_places_rows(places_parquet, countries, verified_domains, conflicting_domains, dropped))

    df = pd.DataFrame(rows)
    if df.empty:
        summary = {"target_entities": len(firms), "entities_with_contacts": 0, "strong_contact_entities": 0}
        (output_dir / "unification_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary

    empty_mask = df.value.fillna("").str.strip() == ""
    for r in df[empty_mask].itertuples():
        dropped.append(dict(entity_id=r.entity_id, source=r.source, channel_type=r.channel_type, value="", reason="dropped:empty_value", evidence=""))
    df = df.drop(df[empty_mask].index)

    norm_key = df.value.where(
        df.channel_type != "website",
        df.value.str.replace(r"^https?://(www\.)?", "", regex=True).str.split("/").str[0],
    )
    df["corroborating_sources"] = df.assign(_k=norm_key).groupby(["entity_id", "channel_type", "_k"]).source.transform("nunique")

    # Deduplicate per (entity_id, channel_type, normalized_value), prioritizing strong confidence then source trust
    source_rank = {"registry": 0, "tender": 1, "site": 2, "places": 3}
    df["_rank"] = (df.confidence != "strong").astype(int) * 10 + df.source.map(source_rank).fillna(9)
    df = df.assign(_k=norm_key).sort_values("_rank").drop_duplicates(["entity_id", "channel_type", "_k"]).drop(columns=["_rank"])

    # Foreign branch IDs (e.g., SE:502...) often resolve to parent websites abroad without domestic registry IDs
    foreign_branch = df.entity_id.str.startswith("SE:502") & (df.source == "site") & (df.confidence == "strong")
    foreign_downgraded = int(foreign_branch.sum())
    df.loc[foreign_branch, "confidence"] = "medium"

    # Cross-company collision rule: values shared across >= SHARED_THRESHOLD entities indicate agencies/accountants,
    # unless all sharing firms share a rare distinctive name token (multi-entity sibling brands).
    df["shared_entity_count"] = df.groupby(["channel_type", "_k"]).entity_id.transform("nunique")
    shared_mask = (df.shared_entity_count >= SHARED_THRESHOLD) & (df.confidence == "strong")

    firm_tokens = {
        k: {t for t in name_tokens(n or "") if t not in GENERIC_NAME_TOKENS and len(t) >= 5}
        for k, n in zip(firms.entity_id, firms.company_name, strict=True)
    }
    token_freq = Counter(t for toks in firm_tokens.values() for t in toks)
    sibling_keys: set[tuple[str, str]] = set()
    for (ctype, key), grp in df[shared_mask & (df.shared_entity_count <= SIBLING_MAX_FIRMS)].groupby(["channel_type", "_k"]):
        common_tokens = set.intersection(*(firm_tokens.get(eid, set()) for eid in grp.entity_id.unique()))
        if any(token_freq[t] <= SIBLING_TOKEN_MAX for t in common_tokens):
            sibling_keys.add((ctype, key))

    is_sibling = shared_mask & pd.Series([(t, k) in sibling_keys for t, k in zip(df.channel_type, df._k, strict=True)], index=df.index)
    df["sibling_group"] = is_sibling
    downgrade_mask = shared_mask & ~is_sibling
    df.loc[downgrade_mask, "confidence"] = "medium"
    df = df.drop(columns=["_k"])

    duckdb.from_df(df).write_parquet(str(output_dir / "contacts.parquet"))
    dropped_df = pd.DataFrame(dropped, columns=["entity_id", "source", "channel_type", "value", "reason", "evidence"])
    duckdb.from_df(dropped_df).write_parquet(str(output_dir / "dropped_contacts.parquet"))

    channels_only = df[df.channel_type != "website"]
    strong_entities = set(channels_only[channels_only.confidence == "strong"].entity_id)
    corroborated_entities = set(channels_only[channels_only.corroborating_sources >= 2].entity_id)

    summary = {
        "target_entities": len(firms),
        "entities_with_contacts": int(channels_only.entity_id.nunique()),
        "strong_contact_entities": len(strong_entities),
        "corroborated_entities": len(corroborated_entities),
        "shared_downgraded": dict(Counter(df[downgrade_mask].channel_type)),
        "sibling_preserved": dict(Counter(df[is_sibling].channel_type)),
        "foreign_branch_downgraded": foreign_downgraded,
        "dropped_reasons": dict(Counter(dropped_df.reason)),
        "decision_breakdown": {
            d: int(channels_only[channels_only.entity_id.map(decisions) == d].entity_id.nunique())
            for d in sorted(set(decisions.values()))
        },
    }
    (output_dir / "unification_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
