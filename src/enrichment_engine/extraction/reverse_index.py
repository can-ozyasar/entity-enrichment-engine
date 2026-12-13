"""Offline reverse-index scanner over cached HTML pages for unmatched company legal IDs."""
from __future__ import annotations

import gzip
import json
import re
from multiprocessing import Pool
from pathlib import Path

import duckdb
import pandas as pd

ID_CONTEXT_RE = re.compile(
    r"(siren|siret|rcs|r\.c\.s|company\s*(?:reg\w*\s*)?(?:no|number|num)|"
    r"registered\s+(?:in|number|no)|reg\.?\s*(?:no|nr|number)|i[čc]o|i[čc]\b|"
    r"ič dph|org\.?\s*-?\s*n[ro]\.?|organisationsnummer|cui|cif|reģ|registr|"
    r"kmk|reg\.?\s*kood|y-tunnus|business id)",
    re.I,
)
NUMERIC_ID_RE = re.compile(r"(?<![0-9A-Za-z])((?:[A-Z]{2}\s?)?\d[\d \-\.]{6,14}\d)(?![0-9A-Za-z])")

_INDEX: dict[str, list[str]] = {}


def normalize_id(raw: str) -> str:
    return re.sub(r"[^0-9A-Z]", "", (raw or "").upper())


def scan_cached_page(path: Path) -> list[tuple[str, str, str]]:
    """Scan a single cached JSON/JSON.GZ page against the global ``_INDEX`` map."""
    matches: list[tuple[str, str, str]] = []
    try:
        if str(path).endswith(".gz"):
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                raw_text = fh.read()
        else:
            raw_text = path.read_text(encoding="utf-8")
        data = json.loads(raw_text)
        url, html = (data[0], data[1]) if isinstance(data, list) else (data.get("url", ""), data.get("html", ""))
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html or ""))
    except Exception:
        return matches

    for m in NUMERIC_ID_RE.finditer(text):
        norm = normalize_id(m.group(1))
        if norm in _INDEX and ID_CONTEXT_RE.search(text[max(0, m.start() - 70) : m.start()]):
            quote = text[max(0, m.start() - 70) : m.end() + 30]
            for entity_id in _INDEX[norm]:
                matches.append((entity_id, url, quote))
    return matches


def build_reverse_index_matches(
    unmatched_entities: list[tuple[str, str]],
    cache_pages: list[Path],
    output_parquet: Path,
    workers: int = 6,
) -> dict[str, int]:
    """Scan ``cache_pages`` for ``(entity_id, legal_id)`` pairs without network traffic."""
    global _INDEX
    _INDEX = {}
    for entity_id, legal_id in unmatched_entities:
        norm = normalize_id(legal_id)
        if len(norm) >= 7:
            _INDEX.setdefault(norm, []).append(entity_id)

    with Pool(workers) as pool:
        rows = [item for chunk in pool.imap_unordered(scan_cached_page, cache_pages, chunksize=200) for item in chunk]

    df = pd.DataFrame(rows, columns=["entity_id", "page_url", "quote"]).drop_duplicates(["entity_id", "page_url"])
    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    duckdb.from_df(df).write_parquet(str(output_parquet))
    return {"pages_scanned": len(cache_pages), "indexed_ids": len(_INDEX), "raw_matches": len(df), "matched_entities": int(df.entity_id.nunique()) if not df.empty else 0}
