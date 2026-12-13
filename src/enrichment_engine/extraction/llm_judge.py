"""Schema-constrained, quote-grounded LLM judge client.

The model never generates new company facts: it receives only pre-filtered page text,
outputs a strict JSON schema decision (``yes | no | unsure``), and must supply verbatim
quote(s) present in the source text. Any decision whose quotes fail deterministic
verification is downgraded to ``unsure``.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import time
import unicodedata
from dataclasses import dataclass

DEFAULT_MODEL = "haiku"
TIMEOUT_SECONDS = 600


@dataclass(frozen=True)
class JudgeResult:
    output: dict | None
    input_tokens: int
    output_tokens: int
    cost_usd: float
    duration_seconds: float
    error: str | None


def normalize_alnum(text: str) -> str:
    """Fold Unicode and retain only alphanumeric characters for whitespace/punctuation-insensitive matching."""
    return "".join(ch for ch in unicodedata.normalize("NFKC", text or "").casefold() if ch.isalnum())


def verify_quote(quote: str, page_text: str, min_chars: int = 8) -> bool:
    """Return True if the normalized alphanumeric sequence of ``quote`` appears verbatim in ``page_text``."""
    q = normalize_alnum(quote)
    return len(q) >= min_chars and q in normalize_alnum(page_text)


def verify_nearby_quote(quote: str, page_text: str, max_gap: int = 120, min_chars: int = 8) -> bool:
    """Return True if all tokens of ``quote`` appear in order within ``max_gap`` alphanumeric chars."""
    tokens = [normalize_alnum(tok) for tok in re.findall(r"\w+", quote or "")]
    tokens = [tok for tok in tokens if tok]
    if len("".join(tokens)) < min_chars:
        return False

    haystack = normalize_alnum(page_text)
    pos = haystack.find(tokens[0])
    while pos != -1:
        cursor = pos + len(tokens[0])
        matched = True
        for tok in tokens[1:]:
            found = haystack.find(tok, cursor)
            if found == -1 or found - cursor > max_gap:
                matched = False
                break
            cursor = found + len(tok)
        if matched:
            return True
        pos = haystack.find(tokens[0], pos + 1)
    return False


def verify_all_quotes(quotes: list[str], page_text: str) -> bool:
    """Verify 1-3 supporting quotes; every quote >=4 chars and at least one >=8 chars."""
    if not quotes:
        return False
    lengths = [len(normalize_alnum(q)) for q in quotes]
    return min(lengths) >= 4 and max(lengths) >= 8 and all(verify_nearby_quote(q, page_text, min_chars=4) for q in quotes)


def run_judge(
    system_prompt: str,
    user_prompt: str,
    json_schema: dict,
    model: str = DEFAULT_MODEL,
    effort: str | None = None,
    thinking_tokens: int | None = None,
) -> JudgeResult:
    """Invoke a sandboxed CLI model with tools disabled and strict JSON schema output."""
    cmd = [
        "claude",
        "-p",
        "--model",
        model,
        "--output-format",
        "json",
        "--tools",
        "",
        "--setting-sources",
        "",
        "--strict-mcp-config",
        "--no-session-persistence",
        "--system-prompt",
        system_prompt,
        "--json-schema",
        json.dumps(json_schema),
        *(["--effort", effort] if effort else []),
        user_prompt,
    ]
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="llm-judge-") as workdir:
        try:
            env = dict(os.environ, MAX_THINKING_TOKENS=str(thinking_tokens)) if thinking_tokens is not None else None
            proc = subprocess.run(cmd, cwd=workdir, capture_output=True, text=True, timeout=TIMEOUT_SECONDS, env=env, check=False)
        except subprocess.TimeoutExpired:
            return JudgeResult(None, 0, 0, 0.0, time.monotonic() - started, "timeout")
        except FileNotFoundError:
            return JudgeResult(None, 0, 0, 0.0, time.monotonic() - started, "cli_not_installed")

    duration = time.monotonic() - started
    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return JudgeResult(None, 0, 0, 0.0, duration, f"invalid_json: {proc.stderr[-300:]}")

    usage = payload.get("modelUsage") or {}
    in_tok = sum(
        m.get("inputTokens", 0) + m.get("cacheReadInputTokens", 0) + m.get("cacheCreationInputTokens", 0)
        for m in usage.values()
    )
    out_tok = sum(m.get("outputTokens", 0) for m in usage.values())
    err = (
        None
        if not payload.get("is_error") and payload.get("structured_output") is not None
        else (payload.get("api_error_status") or payload.get("subtype") or "missing_structured_output")
    )
    return JudgeResult(payload.get("structured_output"), in_tok, out_tok, float(payload.get("total_cost_usd") or 0.0), duration, err)
