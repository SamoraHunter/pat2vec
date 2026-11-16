"""LLM-based reranking and explainability."""

from __future__ import annotations

import logging
import os
import re
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Any

import requests

if TYPE_CHECKING:
    import pandas as pd

logger = logging.getLogger(__name__)


def _load_ollama_config() -> tuple[str, str]:
    """Load Ollama configuration from .env file.

    Returns:
        Tuple of (OLLAMA_URL, OLLAMA_MODEL)

    """
    from pat2vec.util.path_safety import safe_file_read

    env_path = None

    # Try to find .env in multiple locations - validate each path
    possible_paths = [
        "pat2vec/.env",
        ".env",
        os.path.join(os.getcwd(), ".env"),
    ]

    for path in possible_paths:
        if os.path.exists(path):
            try:
                safe_file_read(Path.cwd(), path)
                env_path = path
                break
            except (ValueError, FileNotFoundError):
                continue

    ollama_url = None
    ollama_model = None

    if env_path:
        try:
            with open(env_path) as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue

                    if "=" in line:
                        key, value = line.split("=", 1)
                        key = key.strip()
                        value = value.strip().strip("\"'")

                        if key == "OLLAMA_URL" and ollama_url is None:
                            ollama_url = value
                        elif key == "OLLAMA_MODEL" and ollama_model is None:
                            ollama_model = value
        except Exception:
            pass

    # Return defaults or loaded values
    url = ollama_url or os.environ.get("OLLAMA_URL", "http://localhost:11434")

    model = ollama_model or os.environ.get("OLLAMA_MODEL", "gemma4-12b-q8-256k:latest")

    return url, model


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
        ollama_model: str | None = None,
    ):
        """Initialize LLM judge.

        Args:
            mode: Scoring mode - "none", "cross_encoder", or "llm".
            local_url: URL for local vLLM/Ollama endpoint.
            model_name: Model name for cross-encoder.
            ollama_model: Model name for Ollama endpoint (reads from .env if not provided).

        """
        self.mode = mode

        # Load config from .env file
        # Load config from .env file (only model needed)
        _, env_model = _load_ollama_config()

        # Use provided URL, fall back to environment, then .env config
        self.local_url = (
            local_url
            or os.environ.get("OLLAMA_BASE_URL")
            or os.environ.get("OLLAMA_URL")
            or "http://localhost:11434"
        )

        self.model_name = model_name
        self.ollama_model = ollama_model or env_model or "gemma4-12b-q8-256k:latest"

        self._cross_encoder: Any | None = None
        self._llm_client: Any | None = None

    def _get_cross_encoder(self) -> Any:
        """Get or initialize cross-encoder model."""
        if self._cross_encoder is not None:
            return self._cross_encoder

        try:
            import os
            from pathlib import Path

            from sentence_transformers import CrossEncoder

            project_root = Path(os.getcwd()).resolve()
            models_dir = project_root / "models"
            resolved_models_dir = models_dir.resolve()

            local_path = models_dir / self.model_name
            resolved_local_path = local_path.resolve()

            if not str(resolved_local_path).startswith(str(resolved_models_dir)):
                msg = f"Invalid model name: {self.model_name}"
                raise ValueError(msg)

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
                self.timeout = 180  # Increased from 120s to handle slow model loads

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
                    timeout=self.timeout,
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
        import time

        max_retries = 2
        base_timeout = 120

        client = self._get_llm_client()

        # Warm-up check before first use
        if not hasattr(self, "_warming_done"):
            self._warmup_llm(client)

        prompt = f"""Document Classification Task

Definition: {query_definition}

Document Text (first 3500 chars):
{text[:3500]}

Instructions:
1. Does this document match the definition?
2. Answer ONLY "YES" or "NO"

Response:"""

        for attempt in range(1, max_retries + 1):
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

                # Success - return early
                return score, evidence

            except requests.exceptions.ReadTimeout as e:
                print(
                    f"[LLM Judge {query_name}] Read timeout on attempt {attempt}: {e}",
                )
                if attempt < max_retries:
                    delay = base_timeout * (2 ** (attempt - 1))
                    print(f"   Retrying in {delay}s...")
                    time.sleep(delay)

            except requests.exceptions.ConnectionError as e:
                print(
                    f"[LLM Judge {query_name}] Connection error on attempt {attempt}: {e}",
                )
                if attempt < max_retries:
                    delay = base_timeout * (2 ** (attempt - 1))
                    print(f"   Retrying in {delay}s...")
                    time.sleep(delay)

            except Exception as e:
                warnings.warn(
                    f"[LLM Judge {query_name}] Scoring failed on attempt {attempt}: {e}",
                    stacklevel=2,
                )
                if attempt >= max_retries:
                    return 0.5, None
                time.sleep(base_timeout)

        # All retries exhausted - return neutral score
        print(
            f"[LLM Judge {query_name}] All {max_retries} attempts exhausted, returning neutral score",
        )
        return 0.5, None

    def _warmup_llm(self, client) -> None:
        """Warm up LLM by checking API availability before scoring.

        Tests that Ollama is running and model is loaded.
        Sets flag to avoid re-warming on subsequent calls.
        Includes retry logic with exponential backoff for transient timeout errors.
        """
        import time

        max_retries = 3
        base_timeout = 120
        base_delay = 5

        print(f"Warming up Ollama at {self.local_url}...")

        # Check API health first (short timeout)
        try:
            response = requests.get(
                f"{self.local_url}/",
                timeout=10,
            )

            if response.status_code != 200:
                print(f"⚠ Ollama API responded with status: {response.status_code}")
                print("   Will still attempt model warmup...")
            else:
                print("✓ Ollama API healthy")
        except requests.exceptions.ConnectionError as e:
            print(f"✗ Cannot connect to Ollama at {self.local_url}: {e}")
            print("  LLM scoring will be skipped")
            self._warming_done = True
            return
        except Exception as e:
            print(f"⚠ Health check failed: {e}")
            print("  Will still attempt model warmup...")

        # Try loading/model warmup with retries and exponential backoff
        for attempt in range(1, max_retries + 1):
            try:
                print(
                    f"Warming up model '{self.ollama_model}' (attempt {attempt}/{max_retries})...",
                )

                result = requests.post(
                    f"{self.local_url}/api/generate",
                    json={
                        "model": self.ollama_model,
                        "prompt": ".",
                        "stream": False,
                        "options": {"num_predict": 1},
                    },
                    timeout=base_timeout * attempt,  # Exponential backoff on timeout
                )

                if result.status_code == 200:
                    print(f"✓ Model '{self.ollama_model}' warmed up successfully")
                    break
                print(
                    f"⚠ Model warmup incomplete (status: {result.status_code}, response: {result.text[:100]})",
                )

            except requests.exceptions.ReadTimeout as e:
                print(f"⚠ Warmup read timeout on attempt {attempt}: {e}")
                if attempt < max_retries:
                    delay = base_delay * (2 ** (attempt - 1))
                    print(f"   Retrying in {delay}s...")
                    time.sleep(delay)

            except requests.exceptions.ConnectionError as e:
                print(f"✗ Connection error on attempt {attempt}: {e}")
                if attempt < max_retries:
                    delay = base_delay * (2 ** (attempt - 1))
                    print(f"   Retrying in {delay}s...")
                    time.sleep(delay)

            except Exception as e:
                print(f"⚠ Unexpected warmup error on attempt {attempt}: {e}")
                if attempt < max_retries:
                    delay = base_delay * (2 ** (attempt - 1))
                    print(f"   Retrying in {delay}s...")
                    time.sleep(delay)

        # Mark as warmed regardless of outcome to avoid infinite retry loops
        self._warming_done = True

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
    df: pd.DataFrame,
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
