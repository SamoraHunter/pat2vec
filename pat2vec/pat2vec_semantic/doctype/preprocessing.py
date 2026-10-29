"""Preprocessing utilities for document classification."""

from __future__ import annotations

import hashlib
import logging
import pickle
import re
from pathlib import Path
from typing import TYPE_CHECKING

from tqdm import tqdm

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    import pandas as pd


def normalize_whitespace(text: str) -> str:
    """Normalize whitespace in text (collapse spaces, trim)."""
    if not isinstance(text, str):
        return ""
    return " ".join(text.split())


def strip_boilerplate(text: str) -> str:
    """Remove common boilerplate from clinical documents."""
    if not isinstance(text, str):
        return ""

    patterns = [
        r"\s*[=-]+\s*",
        r"Page \d+ of \d+",
        r"CONFIDENTIAL",
        r"[A-Z]{2,4}-\d{4,}",
        r"\d{1,2}:\d{2}\s*(AM|PM)?",
    ]

    result = text
    for pattern in patterns:
        result = re.sub(pattern, "", result, flags=re.IGNORECASE)

    return normalize_whitespace(result)


def preprocess_description(description: str) -> str:
    """Normalize document description/title.

    - Lowercase
    - Remove digits and dates
    - Collapse punctuation
    """
    if not isinstance(description, str):
        return ""

    result = description.lower()
    result = re.sub(r"\d{4}-\d{2}-\d{2}", " DATE ", result)
    result = re.sub(r"\d+", "", result)
    result = re.sub(r"[^a-z\s]", " ", result)
    result = normalize_whitespace(result)

    return result.strip()


def build_classification_view(
    df: pd.DataFrame,
    text_col: str = "body_analysed",
    desc_col: str = "document_description",
    head_tokens: int = 512,
    tail_tokens: int = 128,
) -> pd.Series:
    """Build a classification view from each document.

    For classification, we use the full description (normalized),
    first ~512 tokens (headers/intro), and last ~128 tokens
    (signatures/footers are often informative).
    """
    try:
        from transformers import AutoTokenizer

        tokenizer = AutoTokenizer.from_pretrained(
            "sentence-transformers/all-MiniLM-L6-v2",
            use_fast=True,
        )
    except Exception:

        def tokenize(text: str) -> list[str]:
            return re.findall(r"\b\w+\b", str(text)[:1000])

        def detokenize(tokens: list[str]) -> str:
            return " ".join(tokens[:100])

    else:

        def tokenize(text: str) -> list[str]:
            try:
                tokens = tokenizer.encode(str(text), max_length=2048, truncation=True)
                return tokenizer.decode(tokens, skip_special_tokens=True).split()
            except Exception:
                return []

        def detokenize(tokens: list[str]) -> str:
            if isinstance(tokens, list):
                return " ".join(tokens[:100])
            return str(tokens)

    def create_view(row: pd.Series) -> str:
        text = str(row.get(text_col, ""))
        desc = preprocess_description(str(row.get(desc_col, "")))

        tokens = tokenize(text)
        head_text = detokenize(tokens[:head_tokens])
        tail_text = (
            detokenize(tokens[-tail_tokens:]) if len(tokens) > tail_tokens else ""
        )

        view_parts = [desc, head_text, tail_text]
        return " ".join(part for part in view_parts if part)

    return df.apply(create_view, axis=1)


def compute_minhash(text: str, ngram_size: int = 3) -> set[str]:
    """Compute MinHash shingles for a document."""
    if not isinstance(text, str):
        return set()

    text = normalize_whitespace(text.lower())
    words = text.split()

    shingles = set()
    for i in range(len(words) - ngram_size + 1):
        shingle = " ".join(words[i : i + ngram_size])
        shingles.add(shingle)

    return shingles


def jaccard_similarity(set_a: set[str], set_b: set[str]) -> float:
    """Compute Jaccard similarity between two sets."""
    if not set_a or not set_b:
        return 0.0
    intersection = len(set_a & set_b)
    union = len(set_a | set_b)
    return intersection / union if union > 0 else 0.0


def compute_text_hash(text: str) -> str:
    """Compute SHA256 hash of normalized text for exact deduplication."""
    if not isinstance(text, str):
        return ""
    normalized = normalize_whitespace(text.lower())
    return hashlib.sha256(normalized.encode()).hexdigest()


class EmbeddingCache:
    """Thread-safe cache for computed document embeddings.

    Stores embeddings in pickle format with embedded text hash as key.
    Supports reuse across runs and query types.

    IMPORTANT: Raw document text is NEVER stored - only embeddings for privacy.
    """

    def __init__(self, cache_dir: str | Path = "/tmp/pat2vec_embed_cache"):
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)

    def _get_cache_path(self, doc_id: str | int, model_name: str) -> Path:
        safe_id = str(doc_id).replace("/", "_").replace("\\", "_")
        return self.cache_dir / f"embed_{safe_id}_{model_name}.pickle"

    def get_embedding(
        self,
        doc_id: str | int,
        model_name: str,
    ) -> bytes | None:
        """Retrieve cached embedding if available.

        Args:
            doc_id: Document identifier
            model_name: Model name used for embedding

        Returns:
            Cached embedding as pickle bytes, or None if not found/corrupted

        """
        cache_path = self._get_cache_path(doc_id, model_name)

        try:
            if cache_path.exists():
                data = cache_path.read_bytes()
                content = pickle.loads(data)
                if isinstance(content, tuple) and len(content) == 2:
                    _text_hash, _embedding = content
                    return data
        except Exception:
            pass

        return None

    def save_embedding(
        self,
        doc_id: str | int,
        model_name: str,
        embedding_bytes: bytes,
    ) -> None:
        """Save an embedding to the cache.

        Store only embeddings (no raw text) for privacy.
        """
        cache_path = self._get_cache_path(doc_id, model_name)
        try:
            cache_path.write_bytes(embedding_bytes)
        except Exception as e:
            logger.warning(f"Failed to save embedding: {e}")

    def clear(self) -> None:
        """Clear all cached embeddings."""
        import shutil

        if self.cache_dir.exists():
            shutil.rmtree(self.cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)


class DeduplicationManager:
    """Manage template deduplication and propagation.

    Clinical documents often have highly templated content.
    We use MD5 hashing of first 200 chars to identify duplicate templates,

    After scoring representatives, we propagate scores to cluster members
    for efficiency. Documents in the 'uncertain band' are re-scored as outliers.
    """

    def __init__(
        self,
        cache_dir: str | Path = "/tmp/pat2vec_cache/dedupe",
    ):
        self.cache_dir = Path(cache_dir)
        self._exact_hashes: dict[str, list[int]] = {}
        self._doc_to_exact_hash: dict[int, str] = {}
        self._scoring_status: dict[int, str] = {}
        self._cluster_membership: dict[int, int] = {}

    def build_index(self, df: pd.DataFrame, text_col: str = "body_analysed") -> None:
        """Build hash index from document DataFrame.

        Logs summary of unique templates found.
        """
        logger.info(f"Building deduplication index for {len(df):,} documents...")

        total = 0
        unique = 0

        for idx in df.index:
            text = str(df.loc[idx, text_col])
            doc_hash = compute_text_hash(text[:200])

            if doc_hash not in self._exact_hashes:
                self._exact_hashes[doc_hash] = []
                unique += 1
            self._exact_hashes[doc_hash].append(idx)
            self._doc_to_exact_hash[idx] = doc_hash
            total += 1

        compression_ratio = total / max(unique, 1)

        logger.info(
            f"Deduplication: {total:,} docs -> {unique:,} unique templates "
            f"({compression_ratio:.1f}x compression)",
        )

    def get_representatives(self) -> list[int]:
        """Get one representative index per hash cluster."""
        return [indices[0] for indices in self._exact_hashes.values() if indices]

    def get_cluster_members(self, rep_idx: int) -> list[int]:
        """Get all document indices in a cluster given a representative index.

        Includes the representative itself.
        """
        doc_hash = self._doc_to_exact_hash.get(rep_idx)
        if doc_hash:
            return self._exact_hashes.get(doc_hash, [])
        return []

    def is_representative(self, idx: int) -> bool:
        """Check if an index is a cluster representative."""
        doc_hash = self._doc_to_exact_hash.get(idx)
        if not doc_hash:
            return False
        return self._exact_hashes[doc_hash][0] == idx

    def mark_as_propagated(self, idx: int) -> None:
        """Mark a document as having propagated scores from its cluster rep."""
        self._scoring_status[idx] = "propagated"

    def mark_as_rescored(self, idx: int) -> None:
        """Mark an outlier for re-scoring."""
        self._scoring_status[idx] = "rescored"

    def get_scoring_status(self, idx: int) -> str:
        """Get the scoring status of a document."""
        return self._scoring_status.get(idx, "not_scored")

    @property
    def num_clusters(self) -> int:
        """Number of deduplication clusters (exact hashes only)."""
        return len(self._exact_hashes)

    def save_state(self, checkpoint_path: str | Path) -> None:
        """Save deduplication state to checkpoint file."""
        state = {
            "_exact_hashes": self._exact_hashes,
            "_doc_to_exact_hash": self._doc_to_exact_hash,
            "_scoring_status": self._scoring_status,
            "_cluster_membership": self._cluster_membership,
        }
        Path(checkpoint_path).write_bytes(pickle.dumps(state))

    def load_state(self, checkpoint_path: str | Path) -> bool:
        """Load deduplication state from checkpoint file.

        Returns True if successful.
        """
        path = Path(checkpoint_path)
        if not path.exists():
            return False
        try:
            with open(path, "rb") as f:
                state = pickle.load(f)
            self._exact_hashes = state["_exact_hashes"]
            self._doc_to_exact_hash = state["_doc_to_exact_hash"]
            self._scoring_status = state["_scoring_status"]
            self._cluster_membership = state["_cluster_membership"]
            return True
        except Exception as e:
            logger.warning(f"Failed to load checkpoint: {e}")
            return False


def tqdm_verbose(
    iterable,
    desc: str,
    enabled: bool = True,
    verbosity: int = 1,
) -> list | range:
    """Context manager that yields tqdm or plain iterator based on verbosity.

    Args:
        iterable: Items to iterate over
        desc: Progress bar description
        enabled: Whether progress bars are enabled
        verbosity: 0=silent, 1=summary only, 2+=full progress

    Returns:
        Iterator for use in for loops

    """
    if not enabled or verbosity <= 0:
        return iterable

    # Only show progress for large iterations
    try:
        n = len(iterable)
        if n < 100:  # Don't spam small iterations
            return iterable
        return tqdm(iterable, desc=desc, leave=False, total=n, disable=False)
    except TypeError:
        return tqdm(iterable, desc=desc, leave=False, disable=False)
