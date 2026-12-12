"""Offline E.164 phone syntax, line-type, and country-consistency validator."""
from __future__ import annotations

from pathlib import Path

import duckdb
import phonenumbers
from phonenumbers import PhoneNumberType


LINE_TYPE_LABELS: dict[int, str] = {
    PhoneNumberType.FIXED_LINE: "landline",
    PhoneNumberType.MOBILE: "mobile",
    PhoneNumberType.FIXED_LINE_OR_MOBILE: "ambiguous",
    PhoneNumberType.TOLL_FREE: "toll_free",
    PhoneNumberType.PREMIUM_RATE: "premium",
    PhoneNumberType.SHARED_COST: "shared_cost",
    PhoneNumberType.VOIP: "voip",
    PhoneNumberType.UNKNOWN: "unknown",
}


def inspect_phone(value: str, company_country: str) -> tuple[str, bool, bool, str, bool]:
    """Return ``(number_country, is_valid, is_possible, line_type, matches_company_country)``."""
    region = "GB" if company_country == "UK" else (company_country or None)
    try:
        parsed = phonenumbers.parse(value, region)
    except phonenumbers.NumberParseException:
        return "", False, False, "unparseable", False

    num_country = phonenumbers.region_code_for_number(parsed) or ""
    expected_region = "GB" if company_country == "UK" else company_country
    return (
        num_country,
        phonenumbers.is_valid_number(parsed),
        phonenumbers.is_possible_number(parsed),
        LINE_TYPE_LABELS.get(phonenumbers.number_type(parsed), "other"),
        num_country == expected_region,
    )


def audit_phone_channels(
    contacts_parquet: Path,
    entities_parquet: Path,
    output_parquet: Path,
) -> dict[str, int]:
    """Validate all phone channels against company country codes and write audit Parquet."""
    df = duckdb.sql(
        f"""
        SELECT c.entity_id, c.value, c.confidence, e.country AS company_country
        FROM read_parquet('{contacts_parquet}') c
        JOIN read_parquet('{entities_parquet}') e USING (entity_id)
        WHERE c.channel_type = 'phone'
        """
    ).df()

    results = [inspect_phone(v, cc) for v, cc in zip(df.value, df.company_country, strict=True)]
    df["number_country"] = [r[0] for r in results]
    df["is_valid"] = [r[1] for r in results]
    df["is_possible"] = [r[2] for r in results]
    df["line_type"] = [r[3] for r in results]
    df["country_match"] = [r[4] for r in results]

    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    duckdb.from_df(df).write_parquet(str(output_parquet))
    return {
        "total_phones": len(df),
        "valid": int(df.is_valid.sum()),
        "country_matched": int(df.country_match.sum()),
    }
