# Architecture Guide

## Design Principles

1. **Zero Silent Row Deletion:** Every record entering the prioritization queue remains in the output dataset with an explicit `decision`, `blockers`, and `warnings` classification. Out-of-scope, missing-address, or dormant companies are never silently dropped.
2. **Cheapest Deterministic Step First:** Official registry data, regex/rule gates, and DuckDB analytical joins execute before any HTTP fetch or LLM call.
3. **Evidence-First Extraction:** Every populated contact channel preserves `evidence_url`, `quote`, and `confidence` (`strong` vs `medium`).
4. **Zero-Hallucination LLM Boundary:** When an LLM judge is used for residual disambiguation (`extraction/llm_judge.py`), tools are disabled (`--tools ""`), output is constrained via JSON Schema, and any claim whose supporting quote fails `verify_quote` / `verify_nearby_quote` is downgraded to `unsure`.
5. **Privacy-by-Design Separation:** Decision-maker records (`people.parquet`) are isolated from general company channels (`contacts.parquet`) and explicitly tagged `is_personal_data = True`.

## Layer Breakdown

| Layer | Module | Responsibility |
|---|---|---|
| K0 / K1 Prioritization | `prioritization/queue_builder.py`, `scoring_engine.py` | Deduplicate raw registry exports, attach tender/facility liveness proofs, compute empirical Bayes `p_card`, assign waves |
| Multi-Source Unification | `unification/contact_merger.py`, `places_matcher.py`, `firm_enricher.py` | Merge registry + tender + page-verified + geo-directory channels; enforce `SHARED_THRESHOLD=3` collision downgrade and sibling-brand retention |
| Quality & Context Guards | `quality/mx_checker.py`, `phone_validator.py`, `tax_phone_guard.py` | DNS MX/A checks, offline `libphonenumber` E.164 audit, and regex lookbehind guards against VAT/SIREN/agency phone false positives |
| Extraction & Discovery | `extraction/people_extractor.py`, `llm_judge.py`, `reverse_index.py`, `wikidata_lookup.py`, `search_queries.py` | Named-contact filtering, schema-locked LLM judge, offline cache reverse-indexing, Wikidata SPARQL, search query optimization |
| Resilient Ops & Delivery | `ops/resilient_runner.sh`, `ops/flaky_server.py`, `viewer/server.py`, `packaging/delivery_packager.py` | Network outage quarantine, graceful worker refresh, read-only DuckDB catalog UI, SHA-256 verified release bundles |
