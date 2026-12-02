"""Document chunking utilities for long-text processing."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from transformers import PreTrainedTokenizer


logger = logging.getLogger(__name__)


class DocumentChunker:
    """Chunks long documents into overlapping segments for classification.

    Features:
        - Configurable chunk size and overlap
        - Sentence-based splitting
        - Chunk metadata tracking

    Attributes:
        max_tokens: Maximum tokens per chunk.
        overlap_tokens: Tokens of overlap between chunks.

    """

    def __init__(
        self,
        tokenizer: PreTrainedTokenizer,
        max_tokens: int = 4000,
        overlap_tokens: int = 400,
    ):
        """Initialize document chunker.

        Args:
            tokenizer: HuggingFace tokenizer for token counting.
            max_tokens: Maximum tokens per chunk (including hypothesis).
            overlap_tokens: Tokens of overlap between consecutive chunks.

        """
        self.tokenizer = tokenizer
        self.max_tokens = max_tokens
        self.overlap_tokens = overlap_tokens

    def chunk_text(
        self,
        text: str,
        reserve_tokens: int = 100,
    ) -> list[dict[str, Any]]:
        """Split document into overlapping chunks.

        Args:
            text: Document text to chunk.
            reserve_tokens: Tokens reserved for hypothesis/premise separation.

        Returns:
            List of chunk dicts with 'text' and 'token_count'.

        """
        if not text.strip():
            return []

        total_tokens = self._count_tokens(text)
        available_tokens = self.max_tokens - reserve_tokens

        if total_tokens <= available_tokens:
            return [
                {
                    "text": text,
                    "token_count": total_tokens,
                    "chunk_index": 0,
                    "total_chunks": 1,
                },
            ]

        sentences = self._split_into_sentences(text)

        chunks = []
        current_chunk = ""
        current_tokens = 0

        for sentence in sentences:
            sentence_tokens = self._count_tokens(sentence)

            if current_tokens + sentence_tokens > available_tokens and current_chunk:
                chunks.append(
                    {
                        "text": current_chunk.strip(),
                        "token_count": current_tokens,
                        "chunk_index": len(chunks),
                        "total_chunks": 0,
                    },
                )

                current_chunk = self._get_overlap(current_chunk)
                current_tokens = self._count_tokens(current_chunk)

            current_chunk += sentence
            current_tokens += sentence_tokens

        if current_chunk:
            chunks.append(
                {
                    "text": current_chunk.strip(),
                    "token_count": current_tokens,
                    "chunk_index": len(chunks),
                    "total_chunks": 0,
                },
            )

        for _i, chunk in enumerate(chunks):
            chunk["total_chunks"] = len(chunks)

        return chunks

    def _count_tokens(self, text: str) -> int:
        """Count tokens in text.

        Args:
            text: Text to count tokens for.

        Returns:
            Token count.

        """
        encoded = self.tokenizer(text, truncation=False)
        return len(encoded.input_ids)

    def _split_into_sentences(self, text: str) -> list[str]:
        """Split text into sentences.

        Uses regex-based sentence boundary detection.

        Args:
            text: Document text.

        Returns:
            List of sentence strings.

        """
        import re

        pattern = r"(?<=[.!?])\s+(?=[A-Z])"
        sentences = re.split(pattern, text)

        return [s.strip() for s in sentences if s.strip()]

    def _get_overlap(self, text: str) -> str:
        """Extract trailing portion of text as overlap.

        Args:
            text: Chunk text.

        Returns:
            Overlap text containing last portion.

        """
        encoded = self.tokenizer(text, truncation=False)
        token_ids = encoded.input_ids

        if len(token_ids) <= self.overlap_tokens:
            return text

        overlap_tokens = token_ids[-self.overlap_tokens :]

        overlap_text = self.tokenizer.decode(
            overlap_tokens,
            skip_special_tokens=True,
        )

        return overlap_text.strip()


def aggregate_chunk_scores(
    chunk_results: list[dict[str, Any]],
    aggregation_method: str = "max",
) -> dict[str, Any]:
    """Aggregate classification scores across chunks.

    Args:
        chunk_results: List of chunk classification results.
        aggregation_method: 'max', 'mean', or 'weighted_mean'.

    Returns:
        Aggregated results with combined scores.

    """
    if not chunk_results:
        return {"labels": [], "scores": []}

    all_labels = chunk_results[0].get("labels", [])
    if not all_labels:
        return {"labels": [], "scores": []}

    score_matrix = []
    for result in chunk_results:
        scores = result.get("scores", [])
        if len(scores) == len(all_labels):
            score_matrix.append(scores)

    if not score_matrix:
        return {"labels": all_labels, "scores": [0.0] * len(all_labels)}

    aggregated_scores = []

    for label_idx in range(len(all_labels)):
        label_scores = [matrix[label_idx] for matrix in score_matrix]

        if aggregation_method == "max":
            aggregated_scores.append(max(label_scores))
        elif aggregation_method == "mean":
            aggregated_scores.append(sum(label_scores) / len(label_scores))
        elif aggregation_method == "weighted_mean":
            weights = _compute_chunk_weights(len(chunk_results))
            weighted_sum = sum(
                s * w for s, w in zip(label_scores, weights, strict=True)
            )
            aggregated_scores.append(weighted_sum)
        else:
            aggregated_scores.append(sum(label_scores) / len(label_scores))

    return {
        "labels": all_labels,
        "scores": aggregated_scores,
    }


def _compute_chunk_weights(num_chunks: int) -> list[float]:
    """Compute position-based weights for chunks.

    Later chunks get slightly higher weight to emphasize
    document conclusion which often contains summary info.

    Args:
        num_chunks: Total number of chunks.

    Returns:
        List of normalized weights.

    """
    if num_chunks == 1:
        return [1.0]

    weights = []
    for i in range(num_chunks):
        weight = 1 + (i / (num_chunks - 1)) * 0.5
        weights.append(weight)

    total = sum(weights)
    return [w / total for w in weights]
