"""Text preprocessing utilities for ModernBERT classification."""

from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)


def clean_document_text(text: str) -> str:
    """Clean and normalize document text.

    Performs:
        - Removes excessive whitespace
        - Normalizes line breaks
        - Removes control characters
        - Strips leading/trailing whitespace

    Args:
        text: Raw document text.

    Returns:
        Cleaned text string.

    """
    if not text or not isinstance(text, str):
        return ""

    text = re.sub(r"\r\n", "\n", text)
    text = re.sub(r"\r", "\n", text)

    text = re.sub(r"\t+", " ", text)

    text = re.sub(r"[^\S\n]+", " ", text)

    text = re.sub(r"\n{3,}", "\n\n", text)

    text = re.sub(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]", "", text)

    return text.strip()


def trim_text_to_token_limit(
    text: str,
    tokenizer: Any,
    max_tokens: int,
) -> tuple[str, int]:
    """Trim text to fit within token limit.

    Args:
        text: Document text.
        tokenizer: HuggingFace tokenizer instance.
        max_tokens: Maximum tokens allowed.

    Returns:
        Tuple of (trimmed_text, original_token_count).

    """
    encoded = tokenizer(text, truncation=False, return_tensors="pt")
    original_tokens = encoded.input_ids.shape[1]

    if original_tokens <= max_tokens:
        return text, original_tokens

    trimmed_encoded = tokenizer(
        text,
        truncation=True,
        max_length=max_tokens,
        return_tensors="pt",
    )

    trim_text = tokenizer.decode(
        trimmed_encoded.input_ids[0],
        skip_special_tokens=True,
    )

    return trim_text, original_tokens


def extract_section_headers(text: str) -> list[str]:
    """Extract section headers from clinical document text.

    Identifies common clinical document section patterns like:
        - "History of Present Illness"
        - "Physical Examination"
        - "Assessment and Plan"

    Args:
        text: Document text.

    Returns:
        List of detected section header strings.

    """
    patterns = [
        r"(?i)(history\s+(?:of\s+)?present\s+illness)",
        r"(?i)(physical\s+examination)",
        r"(?i)(assessment\s+(?:and|\/)\s*plan)",
        r"(?i)(diagnosis)",
        r"(?i)(treatment)",
        r"(?i)(discharge\s+instructions)",
        r"(?i)(medications)",
        r"(?i)(follow-up)",
    ]

    headers = []
    for pattern in patterns:
        matches = re.findall(pattern, text)
        for match in matches:
            if isinstance(match, tuple):
                header = " ".join(m.strip() for m in match if m).strip()
            else:
                header = match.strip()
            if header and header not in headers:
                headers.append(header)

    return headers
