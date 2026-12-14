"""Lightweight outbound PII and credential redaction before external LLM calls."""
from __future__ import annotations

import re

_RE_SK = re.compile(r"sk-[A-Za-z0-9_-]{12,}")
_RE_TOKEN = re.compile(r"(?:ghp|gho|ghs|ghu|xoxb|xoxp|AKIA)[A-Za-z0-9_-]{8,}")
_RE_CN_ID = re.compile(
    r"(?<![0-9A-Za-z])([1-9]\d{5})(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{2}(\d[\dXx])(?![0-9A-Za-z])"
)
_RE_BANK_CARD = re.compile(
    r"(?<![0-9A-Za-z])(\d{4})\d{8,11}(\d{4})(?![0-9A-Za-z])"
)
_RE_CN_PHONE = re.compile(
    r"(?<![0-9A-Za-z])(1[3-9]\d)\d{4}(\d{4})(?![0-9A-Za-z])"
)


def redact_text(text: str) -> str:
    """Mask API keys, Chinese ID cards, bank cards, and mobile numbers.

    Short numeric business IDs (e.g., 10001, 5001, TR10001) are left intact.
    """
    if not text:
        return text
    masked = _RE_SK.sub("sk-***", text)
    masked = _RE_TOKEN.sub("***REDACTED_TOKEN***", masked)
    masked = _RE_CN_ID.sub(r"\1**********\2", masked)
    masked = _RE_BANK_CARD.sub(r"\1********\2", masked)
    masked = _RE_CN_PHONE.sub(r"\1****\2", masked)
    return masked
