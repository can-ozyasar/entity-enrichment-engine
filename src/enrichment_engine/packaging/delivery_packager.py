"""Idempotent, read-only delivery packager with SHA-256 verification manifests."""
from __future__ import annotations

import datetime as dt
from datetime import UTC
import hashlib
import json
import zipfile
from pathlib import Path

import duckdb


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def zip_single_csv(csv_path: Path, zip_path: Path) -> None:
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        zf.write(csv_path, arcname=csv_path.name)
    csv_path.unlink()


def export_delivery_bundle(
    datasets: dict[str, Path],
    output_dir: Path,
    bundle_name: str = "delivery_bundle",
) -> Path:
    """Export Parquet + zipped UTF-8 CSVs + SHA-256 ``MANIFEST.json`` and final archive."""
    bundle_dir = output_dir / bundle_name
    bundle_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    row_counts: dict[str, int] = {}
    for label, src_parquet in datasets.items():
        if not src_parquet.exists():
            continue
        sub = bundle_dir / label
        sub.mkdir(parents=True, exist_ok=True)
        pq_out = sub / f"{label}.parquet"
        csv_tmp = sub / f"{label}.csv"
        zip_out = sub / f"{label}.csv.zip"

        con.execute(f"COPY (SELECT * FROM read_parquet('{src_parquet}')) TO '{pq_out}' (FORMAT parquet, COMPRESSION zstd)")
        con.execute(f"COPY (SELECT * FROM read_parquet('{src_parquet}')) TO '{csv_tmp}' (HEADER, DELIMITER ',')")
        zip_single_csv(csv_tmp, zip_out)

        count = con.execute(f"SELECT count(*) FROM read_parquet('{pq_out}')").fetchone()[0]
        row_counts[pq_out.relative_to(bundle_dir).as_posix()] = count
        row_counts[zip_out.relative_to(bundle_dir).as_posix()] = count

    files_meta: dict[str, dict] = {}
    for p in sorted(bundle_dir.rglob("*")):
        if p.is_file() and p.name != "MANIFEST.json":
            rel = p.relative_to(bundle_dir).as_posix()
            entry: dict = {"bytes": p.stat().st_size, "sha256": sha256_file(p)}
            if rel in row_counts:
                entry["rows"] = row_counts[rel]
            files_meta[rel] = entry

    manifest = {
        "bundle": bundle_name,
        "created_at": dt.datetime.now(UTC).isoformat(timespec="seconds"),
        "files": files_meta,
    }
    (bundle_dir / "MANIFEST.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    archive_path = output_dir / f"{bundle_name}.zip"
    with zipfile.ZipFile(archive_path, "w") as zf:
        for p in sorted(bundle_dir.rglob("*")):
            if p.is_file():
                comp = zipfile.ZIP_STORED if p.suffix in {".zip", ".parquet"} else zipfile.ZIP_DEFLATED
                zf.write(p, arcname=f"{bundle_name}/{p.relative_to(bundle_dir).as_posix()}", compress_type=comp)

    return archive_path
