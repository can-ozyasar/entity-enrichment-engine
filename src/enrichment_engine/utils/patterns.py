"""Shared text normalization, postal regexes, email classification, and context guards."""
from __future__ import annotations

import re
import unicodedata

import phonenumbers
from phonenumbers import PhoneNumberType

ROLE_EMAIL_LOCALS: frozenset[str] = frozenset({
    "info", "infos", "information", "sales", "office", "contact", "kontakt", "mail", "post",
    "posti", "hello", "order", "orders", "export", "import", "admin", "hr", "invoice",
    "invoices", "finance", "reception", "secretary", "support", "service", "shop", "logistics",
    "purchase", "procurement", "company", "offer", "commercial", "accueil", "direction",
    "enquiries", "enquiry", "secretariat", "marketing", "salg", "ordre", "faktura", "kundeservice",
    "myynti", "toimisto", "asiakaspalvelu", "tellimus", "tellimused", "muuk", "myyk", "ostu",
    "ventes", "vente", "ventas", "oficina", "postmottak", "firmapost",
})

FREE_EMAIL_DOMAINS: frozenset[str] = frozenset({
    "gmail.com", "googlemail.com", "hotmail.com", "outlook.com", "live.com", "msn.com",
    "yahoo.com", "yahoo.fr", "yahoo.de", "yahoo.co.uk", "ymail.com", "icloud.com", "me.com",
    "mail.com", "proton.me", "protonmail.com", "yandex.com", "yandex.ru", "mail.ru",
    "gmx.de", "gmx.net", "web.de", "t-online.de", "orange.fr", "free.fr", "wanadoo.fr",
    "laposte.net", "sfr.fr", "seznam.cz", "centrum.cz", "azet.sk", "btinternet.com",
    "aol.com", "telia.com", "online.no", "live.no", "hot.ee", "mail.ee",
})

LEGAL_FORM_TOKENS: frozenset[str] = frozenset({
    "sarl", "sas", "sasu", "sa", "eurl", "sci", "snc", "scop", "gmbh", "ag", "ltd", "limited",
    "llc", "llp", "plc", "inc", "corp", "co", "company", "bv", "nv", "spa", "srl", "ab", "as",
    "oy", "pty", "kg", "ug", "sl", "slu", "sro", "spol", "zoo", "sp", "ou", "pfa",
})

GENERIC_NAME_TOKENS: frozenset[str] = frozenset({
    "etablissements", "ets", "societe", "group", "groupe", "holding", "the", "and", "und",
    "et", "de", "du", "des", "la", "le", "les", "europe", "international", "industries",
    "industrial", "solutions", "services", "systems", "trading", "trade",
})

POSTCODE_PATTERNS: dict[str, str] = {
    "FR": r"\b\d{5}\b",
    "GB": r"\b[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2}\b",
    "UK": r"\b[A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2}\b",
    "NO": r"\b\d{4}\b",
    "SE": r"\b\d{3}\s?\d{2}\b",
    "CZ": r"\b\d{3}\s?\d{2}\b",
    "SK": r"\b\d{3}\s?\d{2}\b",
    "DE": r"\b\d{5}\b",
    "ES": r"\b\d{5}\b",
    "FI": r"\b\d{5}\b",
    "LV": r"\bLV-?\d{4}\b",
    "EE": r"\b\d{5}\b",
    "RO": r"\b\d{6}\b",
    "NL": r"\b\d{4}\s?[A-Z]{2}\b",
    "DK": r"\b\d{4}\b",
    "AT": r"\b\d{4}\b",
    "BE": r"\b\d{4}\b",
    "IT": r"\b\d{5}\b",
    "PL": r"\b\d{2}-\d{3}\b",
    "HU": r"\b\d{4}\b",
    "BG": r"\b\d{4}\b",
    "LT": r"\bLT-?\d{5}\b",
    "IE": r"\b[A-Z]\d{2}\s?[A-Z0-9]{4}\b",
}

# Context guards against numeric identifiers misread as telephone numbers
TAX_LOOKBEHIND = 48
TAX_ID_RE = re.compile(
    r"(?:p\.?\s*iva|partita\s*iva|codice\s*fiscale|c\.?\s*f\.?|"
    r"n[°o.]?\s*tva|tva\s*intra|siren|siret|r\.?\s*c\.?\s*s\.?|"
    r"ust-?id(?:-?nr)?|steuernummer|hrb|hra|reg\.?\s*(?:no|nr|id)\.?|"
    r"vat(?:\s*no|\s*number|\s*id)?|company\s*(?:no|number|reg)|"
    r"nip|regon|krs|i[čc]o|di[čc]|y-?tunnus|btw-?nummer|kvk|cui|cif|org\.?\s*nr\.?)"
    r"\s*[:#\-]?\s*$",
    re.I,
)

HOST_LOOKBEHIND = 80
HOST_RE = re.compile(
    r"\b(?:h[eé]bergeur|hosting|hosted\s+by|web\s*design|web\s*agency|agence\s+web|"
    r"r[eé]alisation|conception\s+du\s+site|created\s+by|powered\s+by|"
    r"impressum\s+provider|webmaster|design\s+by)\b",
    re.I,
)
OWNER_RE = re.compile(
    r"\b(?:tel(?:ephone|efon)?|contact|office|si[eè]ge|headquarters|sales|service)\b",
    re.I,
)


def fold_ascii(text: str) -> str:
    """Fold Unicode characters to lowercase ASCII for deterministic matching."""
    normalized = unicodedata.normalize("NFKD", text or "")
    return "".join(ch for ch in normalized if not unicodedata.combining(ch)).casefold()


def name_tokens(name: str) -> list[str]:
    """Tokenize a legal company name after stripping parentheticals and legal suffixes."""
    cleaned = re.sub(r"\([^)]*\)", " ", fold_ascii(name))
    return [tok for tok in re.findall(r"[a-z0-9]+", cleaned) if tok not in LEGAL_FORM_TOKENS]


def is_free_mail(email: str) -> bool:
    """Return True if the email domain belongs to a known consumer webmail provider."""
    if "@" not in email:
        return False
    return email.strip().lower().rsplit("@", 1)[1] in FREE_EMAIL_DOMAINS


def is_role_email(email: str) -> bool:
    """Return True if the local-part represents a generic company mailbox."""
    if "@" not in email or is_free_mail(email):
        return False
    local = email.strip().lower().split("@", 1)[0]
    head = re.split(r"[._-]", local)[0]
    return head in ROLE_EMAIL_LOCALS


def normalize_e164(raw: str, country_code: str) -> str | None:
    """Validate and format a raw phone string to E.164 within the company's region."""
    region = "GB" if country_code == "UK" else country_code
    cleaned = (raw or "").strip()
    if cleaned.startswith("00"):
        cleaned = "+" + cleaned[2:]
    try:
        parsed = phonenumbers.parse(cleaned, region or None)
    except phonenumbers.NumberParseException:
        return None
    if not phonenumbers.is_valid_number(parsed):
        return None
    if region and phonenumbers.region_code_for_number(parsed) != region:
        return None
    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)


def phone_kind(e164_phone: str, country_code: str) -> str:
    """Classify a validated phone number into landline/mobile/voip/toll_free/premium/unknown."""
    region = "GB" if country_code == "UK" else country_code
    try:
        parsed = phonenumbers.parse(e164_phone, region or None)
    except phonenumbers.NumberParseException:
        return "unknown"
    mapping = {
        PhoneNumberType.FIXED_LINE: "landline",
        PhoneNumberType.MOBILE: "mobile",
        PhoneNumberType.FIXED_LINE_OR_MOBILE: "ambiguous",
        PhoneNumberType.VOIP: "voip",
        PhoneNumberType.TOLL_FREE: "toll_free",
        PhoneNumberType.PREMIUM_RATE: "premium",
        PhoneNumberType.SHARED_COST: "shared_cost",
    }
    return mapping.get(phonenumbers.number_type(parsed), "unknown")
