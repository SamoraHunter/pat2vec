"""LLM-based reranking and explainability."""

from __future__ import annotations

import os
import re
import warnings
from typing import Any


class LLMJudge:
    """Local LLM judge for document classification.

    Routes uncertain documents to a local LLM for accurate scoring,
    with optional evidence extraction. Supports two modes:

    - "cross_encoder": Lightweight reranker model (bge-reranker)
    - "llm": Local LLM via vLLM/Ollama endpoint
    """

    def __init__(
        self,
        mode: str = "cross_encoder",
        local_url: str | None = None,
        model_name: str = "BAAI/bge-reranker-base",
        ollama_model: str = "llama2",
    ):
        """Initialize LLM judge.

        Args:
            mode: Scoring mode - "none", "cross_encoder", or "llm".
            local_url: URL for local vLLM/Ollama endpoint.
            model_name: Model name for cross-encoder.
            ollama_model: Model name for Ollama endpoint.

        """
        self.mode = mode
        self.local_url = local_url or os.environ.get(
            "OLLAMA_BASE_URL",
            "http://localhost:11434",
        )
        self.model_name = model_name
        self.ollama_model = ollama_model

        self._cross_encoder: Any | None = None
        self._llm_client: Any | None = None

    def _get_cross_encoder(self) -> Any:
        """Get or initialize cross-encoder model."""
        if self._cross_encoder is not None:
            return self._cross_encoder

        try:
            import os

            from sentence_transformers import CrossEncoder

            project_root = os.getcwd()
            local_path = os.path.join(project_root, "models", self.model_name)

            if os.path.exists(local_path) and os.path.isdir(local_path):
                self._cross_encoder = CrossEncoder(local_path)
            else:
                error_msg = (
                    f"Cross-encoder model not found locally: {self.model_name}. "
                    f"Searched: models/{self.model_name}"
                )
                if os.environ.get("PYTEST_CURRENT_TEST") or os.environ.get("CI"):
                    error_msg += (
                        "\nModel downloads are disabled during testing. "
                        "Use @mock.patch('sentence_transformers.CrossEncoder') to test."
                    )
                raise FileNotFoundError(error_msg)
        except Exception as e:
            msg = f"Failed to load cross-encoder: {e}"
            raise RuntimeError(msg) from e

        return self._cross_encoder

    def _get_llm_client(self) -> Any:
        """Get or initialize LLM client."""
        if self._llm_client is not None:
            return self._llm_client

        import requests  # Import here to avoid unused import unless needed

        class OllamaClient:
            def __init__(self, url: str):
                self.url = url.rstrip("/")

            def generate(
                self,
                prompt: str,
                model: str = "llama2",
            ) -> dict[str, Any]:
                response = requests.post(
                    f"{self.url}/api/generate",
                    json={
                        "model": model,
                        "prompt": prompt,
                        "stream": False,
                    },
                    timeout=30,
                )
                return response.json()

        try:
            self._llm_client = OllamaClient(self.local_url)
        except Exception as e:
            msg = f"Failed to initialize LLM client: {e}"
            raise RuntimeError(msg) from e

        return self._llm_client

    def score_document(
        self,
        text: str,
        query_name: str,
        query_definition: str,
        threshold_low: float = 0.25,
        threshold_high: float = 0.75,
    ) -> tuple[float, str | None]:
        """Score a single document using the configured mode.

        Returns score in [0, 1] and optional evidence quote.
        """
        text_preview = text[:4000]

        if self.mode == "cross_encoder":
            return self._score_cross_encoder(text_preview, query_definition)
        if self.mode == "llm":
            return self._score_llm(text_preview, query_name, query_definition)
        return 0.5, None

    def _score_cross_encoder(
        self,
        text: str,
        query_definition: str,
    ) -> tuple[float, None]:
        """Score using cross-encoder model."""
        ce = self._get_cross_encoder()

        pairs = [[query_definition, text]]
        scores = ce.predict(pairs)

        score = float(scores[0])
        score_norm = (score + 3) / 6
        return max(0.0, min(1.0, score_norm)), None

    def _score_llm(
        self,
        text: str,
        query_name: str,
        query_definition: str,
    ) -> tuple[float, str | None]:
        """Score using local LLM via constrained Yes/No prompt."""
        client = self._get_llm_client()

        prompt = f"""Document Classification Task

Definition: {query_definition}

Document Text (first 3500 chars):
{text[:3500]}

Instructions:
1. Does this document match the definition?
2. Answer ONLY "YES" or "NO"

Response:"""

        try:
            result = client.generate(prompt, model=self.ollama_model)
            response_text = result.get("response", "").strip().lower()

            has_yes = bool(re.search(r"\byes\b", response_text))
            has_no = bool(re.search(r"\bno\b", response_text))

            if has_yes and not has_no:
                score = 0.9
                evidence = self._extract_evidence(response_text)
            elif has_no and not has_yes:
                score = 0.1
                evidence = self._extract_evidence(response_text)
            else:
                score = 0.5
                evidence = None

        except Exception as e:
            warnings.warn(
                f"LLM scoring failed: {e}",
                stacklevel=2,
            )
            score = 0.5
            evidence = None

        return score, evidence

    def _extract_evidence(self, response: str) -> str | None:
        """Extract evidence quote from LLM response."""
        match = re.search(
            r"evidence:\s*(.+?)(?:\n|$)",
            response,
            re.IGNORECASE,
        )
        if match:
            return match.group(1).strip()[:200]
        return None


def route_to_judge(
    df,
    fused_scores: list[float] | tuple[float, ...],
    low_threshold: float = 0.25,
    high_threshold: float = 0.75,
) -> list[int]:
    """Determine which documents should be routed to the LLM judge.

    Documents in the uncertain band [low, high] are prioritized.
    """
    import random

    scores_list = (
        fused_scores.tolist() if hasattr(fused_scores, "tolist") else list(fused_scores)
    )

    uncertain_mask = [low_threshold <= score <= high_threshold for score in scores_list]
    uncertain_indices = [i for i, mask in enumerate(uncertain_mask) if mask]

    if len(uncertain_indices) > 50:
        all_indices = list(range(len(scores_list)))
        random.seed(42)
        audit_size = max(10, int(len(scores_list) * 0.01))
        audit_indices = random.sample(all_indices, audit_size)

        seen = set()
        result = []
        for idx in uncertain_indices[:25] + audit_indices:
            if idx not in seen:
                seen.add(idx)
                result.append(idx)
        return result

    return uncertain_indices
