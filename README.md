# Entity Enrichment Engine

[![CI](https://img.shields.io/badge/CI-pytest%20%2B%20ruff-2e8b57)](#)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776ab)](#)
[![DuckDB](https://img.shields.io/badge/Engine-DuckDB%20%2B%20Parquet-fff000)](#)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

An evidence-first, fault-tolerant **B2B company prioritization, multi-source contact unification, and data quality auditing engine** built with Python, DuckDB, SQLite, and `libphonenumber`.

Designed to transform raw, sparse official business registries into high-precision, auditable company and contact datasets without silent data loss or LLM hallucinations.

---

## Architecture

```mermaid
flowchart LR
    A["Raw Registers & Liveness Proofs<br/>(NACE / SIC / CPV / Tenders)"] --> B["DuckDB Priority Queue<br/>(Zero Row Deletion)"]
    B --> C["K0/K1 Scoring Engine<br/>(Empirical Bayes p_card + Waves)"]
    C --> D["Multi-Source Discovery<br/>(Website Proof, Geo-Places, Wikidata, Reverse Index)"]
    D --> E["Unification & Collision Rules<br/>(Shared Threshold >= 3 + Sibling Brands)"]
    E --> F["Quality & Privacy Guards<br/>(MX/A, E.164, Tax/Agency Regex, KVKK/GDPR Split)"]
    F --> G["Idempotent Delivery & Viewer<br/>(Parquet/CSV + SHA-256 Manifest + DuckDB UI)"]
```

---

## Engineering Highlights & Benchmark Results

Evaluated on multi-country European registry and procurement datasets (**14.7M** raw rows consolidated into **1.64M** unique entities, focusing on **262.7k** target industrial/construction companies):

| Metric | Measured Result | Engineering Mechanism |
|---|---:|---|
| Target-sector contact coverage | **2.7% → 32.3% (~12× lift)** | Multi-source unification (official registers, tenders, geo-places, reverse cache index, Wikidata, targeted search) |
| Live page consistency | **98.1%** (n=1,000 random audit) | Mandatory page-level identity proof (registry ID or name + postcode) |
| Email domain deliverability | **99.2%** across 47,664 domains | Concurrent DNS MX + RFC 5321 A-record fallback verifier with SQLite cache |
| Phone E.164 & region validity | **100%** format compliance (142,165 numbers) | Offline `libphonenumber` parsing + line-type classification |
| False-positive phone retractions | **262** caught & quarantined | Lookbehind context guards (`TAX_ID_RE`, `HOST_RE`) scanning verbatim source quotes |
| Decision-maker source fidelity | **99.3%** (n=300 audit) | Corporate/navigation keyword filters + strict `is_personal_data=True` isolation |
| Constrained LLM judge benchmark | **96.2% accuracy / 0 FP** (n=200) | Schema-locked judge requiring verbatim quote presence in source text |

### Key Problems Solved

1. **Detecting Silent DNS Timeout Loss:** Controlled audits under high concurrency revealed **27%** of sampled negative ("no site") results were caused by transient DNS timeouts. Solved with `ops/resilient_runner.sh`, which probes network health every 20 seconds, quarantines suspect rows (`network_suspects`) on outages, and restarts workers gracefully every 30 minutes to eliminate process aging.
2. **Eliminating LLM Hallucinations:** Replaced generative domain guessing with deterministic candidate generation + page-level verification; kept LLM usage strictly as a quote-grounded judge (`extraction/llm_judge.py`) where unverified quotes are automatically downgraded to `unsure`.
3. **Cross-Company Collision vs. Sibling Brands:** Contacts shared by `>= 3` entities are automatically downgraded from `strong` to `medium` (catching shared accountants and web agencies), while multi-entity corporate branches sharing a rare distinctive name token are preserved (`sibling_group`).
4. **Zero-Downtime Retraction Patches:** Built `quality/tax_phone_guard.py` to detect VAT/SIREN/tax numbers and hosting agency phones from stored quotes without modifying upstream crawl databases.

---

## Quickstart (Synthetic Demo)

A fully synthetic sample dataset (`examples/synthetic_demo/`) is included so you can run the entire pipeline locally in seconds with zero external data or API keys:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Run unit tests
pytest -v

# Run end-to-end synthetic pipeline (Queue -> K0/K1 Scoring -> Unification -> Guards -> SHA-256 Bundle)
python examples/synthetic_demo/run_demo.py

# Launch the read-only DuckDB catalog viewer on the generated outputs
python -m enrichment_engine.viewer.server --data-dir examples/synthetic_demo/outputs --port 8765
```

---

## Project Layout

```text
src/enrichment_engine/
├── prioritization/
│   ├── queue_builder.py       # DuckDB multi-country deduplication & tender/SIRET linking
│   └── scoring_engine.py      # K0 usability gates & empirical Bayes K1 wave router
├── unification/
│   ├── contact_merger.py      # Confidence tiers, shared-value collision & sibling-brand rules
│   ├── places_matcher.py      # DuckDB postcode + Jaccard entity resolution
│   └── firm_enricher.py       # Activity & social metadata enrichment
├── quality/
│   ├── mx_checker.py          # Threaded DNS MX/A verifier with SQLite cache
│   ├── phone_validator.py     # Offline E.164 & line-type auditor
│   └── tax_phone_guard.py     # Regex context guards against VAT/registry/agency phone leaks
├── extraction/
│   ├── people_extractor.py    # Privacy-isolated decision-maker table (is_personal_data=True)
│   ├── llm_judge.py           # Subprocess JSON-schema judge with verbatim quote verification
│   ├── reverse_index.py       # Offline page-cache scanner for unmatched registry IDs
│   ├── search_queries.py      # Targeted query builder & directory blacklist filter
│   └── wikidata_lookup.py     # Keyless SPARQL website resolver
├── ops/
│   ├── resilient_runner.sh    # Network-aware worker supervisor & memory/disk watchdog
│   └── flaky_server.py        # Local HTTP fault-injection server for Range/resume tests
├── packaging/
│   └── delivery_packager.py   # Parquet + zipped CSV + SHA-256 MANIFEST.json bundler
└── viewer/
    ├── server.py & index.html # Local read-only DuckDB catalog browser
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed design decisions and layer contracts.
