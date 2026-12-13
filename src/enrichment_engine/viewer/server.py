"""Read-only local DuckDB catalog viewer for Parquet and CSV pipeline datasets.

Binds strictly to ``127.0.0.1`` and reads files in-place via DuckDB without duplicating data.
"""
from __future__ import annotations

import argparse
import http.server
import json
import socketserver
import threading
import urllib.parse
from pathlib import Path

import duckdb

MAX_ROWS = 200
INDEX_HTML = Path(__file__).resolve().parent / "index.html"


def _quote_sql_str(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _quote_ident(col: str) -> str:
    return '"' + col.replace('"', '""') + '"'


class CatalogState:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.datasets = self._discover()
        self._lock = threading.Lock()
        self._base_con: duckdb.DuckDBPyConnection | None = None
        self._local = threading.local()

    def _discover(self) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for path in sorted(list(self.data_dir.rglob("*.parquet")) + list(self.data_dir.rglob("*.csv"))):
            if "_duckdb_tmp" in path.parts:
                continue
            rel = path.relative_to(self.data_dir).as_posix()
            ds_id = rel.replace("/", "__").replace(".", "_")
            sql = (
                f"read_parquet({_quote_sql_str(str(path))})"
                if path.suffix == ".parquet"
                else f"read_csv({_quote_sql_str(str(path))}, header=true, all_varchar=true, strict_mode=false)"
            )
            out[ds_id] = {"id": ds_id, "name": rel, "path": path, "sql": sql, "size_mb": round(path.stat().st_size / 1048576, 3)}
        return out

    def cursor(self) -> duckdb.DuckDBPyConnection:
        with self._lock:
            if self._base_con is None:
                self._base_con = duckdb.connect()
                self._base_con.execute("SET threads=4; SET memory_limit='2GB'; SET preserve_insertion_order=false;")
        if getattr(self._local, "con", None) is None:
            self._local.con = self._base_con.cursor()
        return self._local.con

    def profile(self, ds_id: str) -> dict:
        ds = self.datasets[ds_id]
        con = self.cursor()
        schema = con.execute(f"DESCRIBE SELECT * FROM {ds['sql']}").fetchall()
        cols = [r[0] for r in schema]
        total = con.execute(f"SELECT count(*) FROM {ds['sql']}").fetchone()[0]
        fill_rates = {}
        for c in cols:
            non_empty = con.execute(
                f"SELECT count(*) FROM {ds['sql']} WHERE {_quote_ident(c)} IS NOT NULL AND CAST({_quote_ident(c)} AS VARCHAR) <> ''"
            ).fetchone()[0]
            fill_rates[c] = round(100.0 * non_empty / total, 1) if total else 0.0
        return {"id": ds_id, "name": ds["name"], "rows": total, "columns": cols, "fill_pct": fill_rates}

    def query_rows(self, ds_id: str, search: str = "", limit: int = 50, offset: int = 0) -> dict:
        ds = self.datasets[ds_id]
        con = self.cursor()
        cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {ds['sql']}").fetchall()]
        limit = max(1, min(MAX_ROWS, limit))
        offset = max(0, offset)

        where_sql = ""
        params: list[str] = []
        if search.strip():
            where_sql = "WHERE " + " OR ".join(f"CAST({_quote_ident(c)} AS VARCHAR) ILIKE ?" for c in cols)
            params = [f"%{search.strip()}%"] * len(cols)

        total_filtered = con.execute(f"SELECT count(*) FROM {ds['sql']} {where_sql}", params).fetchone()[0]
        rows = con.execute(
            f"SELECT * FROM {ds['sql']} {where_sql} LIMIT ? OFFSET ?",
            [*params, limit, offset],
        ).fetchall()
        return {
            "columns": cols,
            "total": total_filtered,
            "rows": [["" if v is None else str(v) for v in r] for r in rows],
        }


def serve(data_dir: Path, port: int = 8765) -> None:
    state = CatalogState(data_dir)

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            return

        def _json(self, payload: object, status: int = 200) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if parsed.path == "/":
                html = INDEX_HTML.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(html)))
                self.end_headers()
                self.wfile.write(html)
                return
            if parsed.path == "/api/datasets":
                self._json([{"id": d["id"], "name": d["name"], "size_mb": d["size_mb"]} for d in state.datasets.values()])
                return
            if parsed.path == "/api/profile":
                ds_id = qs.get("id", [""])[0]
                if ds_id not in state.datasets:
                    self._json({"error": "not_found"}, status=404)
                    return
                self._json(state.profile(ds_id))
                return
            if parsed.path == "/api/rows":
                ds_id = qs.get("id", [""])[0]
                if ds_id not in state.datasets:
                    self._json({"error": "not_found"}, status=404)
                    return
                self._json(
                    state.query_rows(
                        ds_id,
                        search=qs.get("q", [""])[0],
                        limit=int(qs.get("limit", ["50"])[0]),
                        offset=int(qs.get("offset", ["0"])[0]),
                    )
                )
                return
            self._json({"error": "unknown_route"}, status=404)

    class ThreadingTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
        allow_reuse_address = True

    print(f"Serving read-only DuckDB catalog for {data_dir} at http://127.0.0.1:{port}")
    ThreadingTCPServer(("127.0.0.1", port), Handler).serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    serve(args.data_dir, args.port)
