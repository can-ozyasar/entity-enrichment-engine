"""Context-aware guard against numeric tax/registry IDs and agency numbers misparsed as phones.

Inspects verbatim source quotes around extracted phone numbers:
- Rejects numbers immediately preceded by tax/VAT/registration labels (P. IVA, TVA, SIREN, USt-IdNr, NIP, IČO, etc.)
- Rejects numbers located in hosting-provider / web-agency attribution blocks unless overridden by owner keywords.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import duckdb
import phonenumbers

from enrichment_engine.utils.patterns import (
    HOST_LOOKBEHIND,
    HOST_RE,
    OWNER_RE,
    TAX_ID_RE,
    TAX_LOOKBEHIND,
)

REASON_TAX_OR_REGISTRY_ID = "phone_is_tax_or_registry_id"
REASON_HOST_OR_AGENCY = "phone_is_hosting_or_web_agency"


def find_number_offsets(e164: str, quote: str) -> list[int]:
    """Locate start offsets of a phone number's national digits inside a source quote."""
    if not quote:
        return []
    try:
        national = str(phonenumbers.parse(e164, None).national_number)
    except phonenumbers.NumberParseException:
        return []
    pattern = r"(?<!\d)0?" + r"[\s.\-/()]*".join(national) + r"(?!\d)"
    return [m.start() for m in re.finditer(pattern, quote)]


def is_tax_or_registry_id(e164: str, quote: str) -> bool:
    """Return True if a tax or registration label immediately precedes the number in ``quote``."""
    return any(
        TAX_ID_RE.search(quote[max(0, idx - TAX_LOOKBEHIND) : idx])
        for idx in find_number_offsets(e164, quote)
    )


def is_host_or_agency_phone(e164: str, quote: str) -> bool:
    """Return True if the number appears inside a web-agency/hosting attribution block."""
    for idx in find_number_offsets(e164, quote):
        window = quote[max(0, idx - HOST_LOOKBEHIND) : idx]
        last_host = max((m.end() for m in HOST_RE.finditer(window)), default=-1)
        if last_host >= 0 and not OWNER_RE.search(window[last_host:]):
            return True
    return False


def classify_phone_false_positive(e164: str, quote: str) -> str:
    """Return non-empty retraction reason if the phone number is a false positive, else ``''``."""
    if is_tax_or_registry_id(e164, quote):
        return REASON_TAX_OR_REGISTRY_ID
    if is_host_or_agency_phone(e164, quote):
        return REASON_HOST_OR_AGENCY
    return ""


def audit_and_retract(contacts_parquet: Path, output_dir: Path) -> dict:
    """Scan phone channels in ``contacts_parquet`` and write flagged retractions non-destructively."""
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT entity_id, value, quote FROM read_parquet('{contacts_parquet}') WHERE channel_type = 'phone'"
    ).fetchall()

    flagged = [(eid, val, reason, q) for eid, val, q in rows if (reason := classify_phone_false_positive(val, q or ""))]
    output_dir.mkdir(parents=True, exist_ok=True)
    con.execute("CREATE TABLE retractions (entity_id VARCHAR, value VARCHAR, reason VARCHAR, quote VARCHAR)")
    if flagged:
        con.executemany("INSERT INTO retractions VALUES (?, ?, ?, ?)", flagged)
    con.execute(f"COPY retractions TO '{output_dir / 'retracted_phones.parquet'}' (FORMAT parquet)")

    summary = {
        "scanned_phones": len(rows),
        "flagged_retractions": len(flagged),
        "by_reason": {
            r: sum(1 for item in flagged if item[2] == r)
            for r in (REASON_TAX_OR_REGISTRY_ID, REASON_HOST_OR_AGENCY)
        },
        "affected_entities": len({item[0] for item in flagged}),
    }
    (output_dir / "retraction_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
