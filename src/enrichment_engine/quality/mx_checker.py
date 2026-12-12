"""DNS MX / A-record email domain deliverability verifier with SQLite resume cache.

Statuses:
- ``mx``: valid MX record(s) found
- ``a_record``: no MX, but A record exists (RFC 5321 fallback)
- ``null_mx``: explicit RFC 7505 Null MX (``0 .``)
- ``nxdomain``: domain does not exist
- ``no_records``: domain exists but has neither MX nor A record
- ``uncertain``: transient timeout/SERVFAIL (retried on next run)
"""
from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import dns.exception
import dns.resolver
import duckdb
import pandas as pd


def check_domain(domain: str, timeout: float = 3.0, lifetime: float = 8.0) -> tuple[str, str, str]:
    """Query DNS MX (and RFC 5321 A fallback) for a single domain."""
    resolver = dns.resolver.Resolver()
    resolver.timeout = timeout
    resolver.lifetime = lifetime

    try:
        ans = resolver.resolve(domain, "MX")
        records = sorted((r.preference, str(r.exchange).rstrip(".")) for r in ans)
        if len(records) == 1 and records[0][1] in ("", "."):
            return domain, "null_mx", ""
        return domain, "mx", ",".join(host for _, host in records[:3])
    except dns.resolver.NXDOMAIN:
        return domain, "nxdomain", ""
    except (dns.resolver.NoAnswer, dns.resolver.NoNameservers):
        try:
            a_ans = resolver.resolve(domain, "A")
            return domain, "a_record", ",".join(str(r) for r in list(a_ans)[:2])
        except dns.resolver.NXDOMAIN:
            return domain, "nxdomain", ""
        except (dns.resolver.NoAnswer, dns.resolver.NoNameservers):
            return domain, "no_records", ""
        except dns.exception.DNSException:
            return domain, "uncertain", ""
    except dns.exception.DNSException:
        return domain, "uncertain", ""


def verify_email_domains(
    contacts_parquet: Path,
    cache_db: Path,
    output_parquet: Path,
    workers: int = 32,
) -> dict[str, int]:
    """Check unique email domains from ``contacts_parquet`` and emit ``email_mx.parquet``."""
    cache_db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(cache_db)
    con.execute("CREATE TABLE IF NOT EXISTS mx_cache (domain TEXT PRIMARY KEY, status TEXT, mx TEXT)")

    domains = [
        r[0]
        for r in duckdb.sql(
            f"""
            SELECT DISTINCT split_part(lower(value), '@', 2) AS domain
            FROM read_parquet('{contacts_parquet}')
            WHERE channel_type = 'email' AND value LIKE '%@%'
            """
        ).fetchall()
    ]
    cached = {d for (d,) in con.execute("SELECT domain FROM mx_cache WHERE status <> 'uncertain'")}
    pending = [d for d in domains if d and d not in cached]

    if pending:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(check_domain, pending))
        con.executemany("INSERT OR REPLACE INTO mx_cache VALUES (?, ?, ?)", results)
        con.commit()

    df = pd.read_sql_query("SELECT domain, status, mx FROM mx_cache", con)
    con.close()
    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    duckdb.from_df(df).write_parquet(str(output_parquet))
    return dict(df.status.value_counts().to_dict())
