"""Keyless public SPARQL client for matching European registry IDs to official websites via Wikidata."""
from __future__ import annotations

import json
import urllib.parse
import urllib.request
from pathlib import Path

WIKIDATA_PROPERTIES: dict[str, str] = {
    "FR": "P1616",  # SIREN
    "GB": "P2622",  # Companies House ID
    "CZ": "P4156",  # ICO
    "SK": "P4156",
    "NO": "P2333",  # Organisasjonsnummer
    "SE": "P3376",  # Organisationsnummer
    "FI": "P2756",  # Y-tunnus
    "EE": "P6736",
    "LV": "P7461",
    "RO": "P1297",  # CUI
}


def fetch_country_websites(country: str, output_json: Path | None = None, user_agent: str = "entity-enrichment-engine/0.2") -> list[tuple[str, str]]:
    """Query Wikidata SPARQL for ``(registry_id, official_website)`` pairs for ``country``."""
    prop = WIKIDATA_PROPERTIES[country.upper()]
    sparql = f"SELECT ?id ?site WHERE {{ ?c wdt:{prop} ?id . ?c wdt:P856 ?site . }}"
    url = "https://query.wikidata.org/sparql?format=json&query=" + urllib.parse.quote(sparql)
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    with urllib.request.urlopen(req, timeout=90) as resp:
        bindings = json.load(resp)["results"]["bindings"]
    pairs = [(b["id"]["value"], b["site"]["value"]) for b in bindings]
    if output_json:
        output_json.parent.mkdir(parents=True, exist_ok=True)
        output_json.write_text(json.dumps(pairs, ensure_ascii=False), encoding="utf-8")
    return pairs
