"""Unit tests for quote-grounded LLM judge, tax/agency phone guards, search queries, and people filters."""
from __future__ import annotations

from enrichment_engine.extraction.llm_judge import verify_all_quotes, verify_nearby_quote, verify_quote
from enrichment_engine.extraction.people_extractor import clean_person_name
from enrichment_engine.extraction.search_queries import build_query, filter_organic_candidates
from enrichment_engine.quality.tax_phone_guard import (
    REASON_HOST_OR_AGENCY,
    REASON_TAX_OR_REGISTRY_ID,
    classify_phone_false_positive,
)


def test_quote_verification_requires_verbatim_presence():
    page = "Welcome to Nordic Timber Systems GmbH. Registration HRB 10021 Hamburg. Contact info@nordic-timber.example"
    assert verify_quote("HRB 10021 Hamburg", page)
    assert not verify_quote("HRB 99999 Berlin", page)
    assert verify_nearby_quote("Nordic Timber Hamburg", page)
    assert verify_all_quotes(["Nordic Timber", "HRB 10021"], page)


def test_tax_and_hosting_phone_context_guards():
    assert (
        classify_phone_false_positive("+390212345678", "Sede legale Milano - P. IVA: 0212345678 - Tel: +39 02 99887766")
        == REASON_TAX_OR_REGISTRY_ID
    )
    assert (
        classify_phone_false_positive("+33144556677", "Conception du site et hébergement : Agence Web XYZ +33 1 44 55 66 77")
        == REASON_HOST_OR_AGENCY
    )
    assert classify_phone_false_positive("+49405550100", "Kontakt / Sales: +49 40 5550100") == ""


def test_search_query_variants_and_directory_blacklist():
    assert build_query("A", "Nordic Timber GmbH", "Industriestr. 14, Hamburg", "DE", "HRB10021") == '"Nordic Timber" Hamburg'
    assert build_query("D", "Atelier Lumiere SAS", "12 Rue de la Paix, Lyon", "FR", "412345678") == '"Atelier Lumiere" mentions légales Lyon'
    raw = {
        "organic": [
            {"link": "https://www.societe.com/societe/atelier-412345678.html", "title": "Societe.com"},
            {"link": "https://www.atelier-lumiere.example/contact", "title": "Atelier Lumiere Contact"},
            {"link": "https://www.atelier-lumiere.example/catalog.pdf", "title": "Catalog PDF"},
        ]
    }
    candidates = filter_organic_candidates(raw)
    assert len(candidates) == 1
    assert candidates[0][1] == "atelier-lumiere.example"


def test_person_name_cleaner_rejects_corporate_and_navigation_noise():
    assert clean_person_name("Dr. Claire Laurent") == ("Claire Laurent", "")
    assert clean_person_name("Sales Department GmbH")[1] == "corporate_keyword"
    assert clean_person_name("Privacy Policy")[1] == "address_or_menu"
    assert clean_person_name("Support")[1] == "token_count"
