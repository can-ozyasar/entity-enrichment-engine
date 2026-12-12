"""Search API query variants, directory blacklist filtering, and credential loading."""
from __future__ import annotations

import os
import re
import stat
from pathlib import Path
from urllib.parse import urlparse

LEGAL_SUFFIX_RE = re.compile(
    r"\b(sas|sarl|sasu|eurl|sa|snc|sci|scop|sca|ltd|limited|llp|plc|lp|inc|gmbh|ag|bv|nv|spa|srl|s\.a\.s|s\.a\.r\.l|co)\b\.?",
    re.I,
)

DIRECTORY_BLACKLIST: tuple[str, ...] = (
    "societe.com", "pappers.fr", "infogreffe.fr", "verif.com", "manageo.fr", "kompass.com",
    "pagesjaunes.fr", "annuaire-entreprises", "entreprises.lefigaro", "score3.fr", "societeinfo",
    "companieshouse.gov.uk", "find-and-update.company-information", "opencorporates.com",
    "endole.co.uk", "checkcompany", "companycheck", "duedil", "192.com", "yell.com", "yelp.",
    "cylex", "hotfrog", "europages", "dnb.com", "zoominfo", "linkedin.com", "facebook.com",
    "instagram.com", "twitter.com", "x.com", "youtube.com", "tiktok.com", "pinterest.",
    "wikipedia.org", "google.com", "bing.com", "tripadvisor", "trustpilot", "indeed.",
    "glassdoor", "gov.uk", "gouv.fr", "insee.fr", "data.gouv", "northdata", "creditsafe",
    "b2b", "alibaba", "amazon", "ebay", "annuaire", "directory",
)


def simplify_company_name(name: str) -> str:
    cleaned = re.sub(r"\(.*?\)", " ", name or "")
    cleaned = LEGAL_SUFFIX_RE.sub(" ", cleaned)
    return re.sub(r"\s+", " ", re.sub(r"[^\w&' \-]", " ", cleaned)).strip()


def extract_city(address: str, country: str) -> str:
    parts = [p.strip() for p in (address or "").split(",") if p.strip()]
    if not parts:
        return ""
    if country == "GB":
        return re.sub(r"[^A-Za-z \-]", "", parts[-2]).strip() if len(parts) >= 2 else ""
    return re.sub(r"\d", "", parts[-1]).strip()


def format_legal_id(legal_id: str, country: str) -> str:
    digits = re.sub(r"\D", "", legal_id or "")
    if country == "FR" and len(digits) == 9:
        return f"{digits[:3]} {digits[3:6]} {digits[6:9]}"
    return legal_id or ""


def build_query(variant: str, name: str, address: str, country: str, legal_id: str) -> str:
    """Build targeted search query variants: A (name+city), B (name+compact ID), D (legal notice), or quoted ID."""
    clean_name = simplify_company_name(name)
    if variant == "A":
        return f'"{clean_name}" {extract_city(address, country)}'.strip()
    if variant == "B":
        return f"{clean_name} {re.sub(r'[^0-9A-Za-z]', '', legal_id or '')}".strip()
    if variant == "D":
        if country == "FR":
            return f'"{clean_name}" mentions légales {extract_city(address, country)}'.strip()
        return f'"{clean_name}" registered office company number {extract_city(address, country)}'.strip()
    return f'"{clean_name}" "{format_legal_id(legal_id, country)}"'


def root_host(url: str) -> str:
    return re.sub(r"^www\d?\.", "", urlparse(url).netloc.lower())


def filter_organic_candidates(response: dict, limit: int = 5) -> list[tuple[int, str, str, str]]:
    """Extract unique non-directory, non-document candidate hosts from search API results."""
    out: list[tuple[int, str, str, str]] = []
    seen: set[str] = set()
    for rank, item in enumerate(response.get("organic") or [], 1):
        link = item.get("link", "")
        host = root_host(link)
        if not host or host in seen or any(bad in host for bad in DIRECTORY_BLACKLIST):
            continue
        if re.search(r"\.(pdf|doc|xls)x?$", link, re.I):
            continue
        seen.add(host)
        out.append((rank, host, link, (item.get("title") or "")[:120]))
        if len(out) >= limit:
            break
    return out


def load_search_keys() -> list[str]:
    """Load API keys from ``SERPER_API_KEY`` or ``~/.serper_keys`` without logging key values."""
    keys: list[str] = []
    if env_key := os.environ.get("SERPER_API_KEY", "").strip():
        keys.append(env_key)
    for filename in (".serper_keys", ".serper_key"):
        path = Path.home() / filename
        if path.exists():
            if path.stat().st_mode & (stat.S_IRWXG | stat.S_IRWXO):
                print(f"WARNING: ~/{filename} has broad permissions; run chmod 600.")
            keys.extend(line.strip() for line in path.read_text().splitlines() if line.strip() and not line.strip().startswith("#"))
    unique_keys = list(dict.fromkeys(keys))
    if not unique_keys:
        raise SystemExit("No search API key configured (set SERPER_API_KEY or ~/.serper_keys).")
    return unique_keys
