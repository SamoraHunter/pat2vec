"""Query-based document-to-cluster matching using LLM."""

import re
import time

import pandas as pd
import requests


class QueryMatcher:
    """Match documents to clusters using LLM query-based classification.

    Features:
        - Supports configurable domain/task for prompts (default: "document")
        - Fixed cluster ID normalization (str to int)
        - Properly handles "Uncategorized" responses
        - Uses "stream": False in all API calls
        - Increased timeout with "keep_alive" to keep model loaded
    """

    def __init__(
        self,
        ollama_url: str = "http://localhost:11434",
        ollama_model: str = "gemma2:latest",
        max_retries: int = 3,
        timeout: int = 180,
        domain: str = "document",
    ):
        """Initialize QueryMatcher.

        Args:
            ollama_url: URL of Ollama server (without /v1 suffix)
            ollama_model: Model name to use
            max_retries: Number of retry attempts for LLM calls
            timeout: Request timeout in seconds
            domain: Domain/task description for prompts (e.g., "medical document")

        """
        self.ollama_base = ollama_url.rstrip("/")
        self.ollama_model = ollama_model
        self.max_retries = max_retries
        self.timeout = timeout
        self.domain = domain
        self.cluster_info: dict[int, dict] = {}
        self.warmed_up = False

    def _normalize_cluster_id(self, raw_id):
        """Normalize cluster IDs such as 1, '1', or 'cluster_1' to int."""
        if isinstance(raw_id, int):
            return raw_id
        match = re.search(r"(\d+)", str(raw_id))
        return int(match.group(1)) if match else None

    def warmup(self) -> bool:
        """Warm up Ollama server to load model into memory.

        Uses "stream": False and extended timeout (180s)
        to handle cold model loads.
        """
        print(f"Warming up Ollama at {self.ollama_base} with {self.ollama_model}...")

        for attempt in range(self.max_retries):
            try:
                response = requests.post(
                    f"{self.ollama_base}/api/generate",
                    json={
                        "model": self.ollama_model,
                        "prompt": "hi",
                        "stream": False,
                        "keep_alive": "30m",
                    },
                    timeout=max(self.timeout, 180),
                )

                if response.status_code == 200:
                    print(f"Warmup successful for model {self.ollama_model}")
                    self.warmed_up = True
                    return True

                print(
                    f"Warmup returned status {response.status_code}: "
                    f"{response.text[:200]}",
                )
            except Exception as e:
                print(f"Warmup attempt {attempt+1} failed: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(3)

        print("Warning: Ollama warmup incomplete, proceeding anyway...")
        return False

    def fit_cluster_labels(self, cluster_to_label):
        """Store cluster labels for matching.

        Args:
            cluster_to_label: Dict mapping cluster_id to label info
                Must have 'generated_label' key

        This normalizes cluster IDs from str/int to int for consistency.

        """
        normalized: dict[int, dict] = {}
        for cid, info in cluster_to_label.items():
            norm_id = self._normalize_cluster_id(cid)
            if norm_id is not None:
                normalized[norm_id] = info.copy()

        self.cluster_info = normalized
        print(f"Loaded {len(self.cluster_info)} cluster labels")

    def build_prompt_for_query(
        self,
        query_text: str,
        top_k_clusters: int = 5,
    ):
        """Build prompt for matching a single query to clusters.

        Args:
            query_text: The document text/query
            top_k_clusters: Number of candidate clusters to consider

        Returns:
            Tuple of (prompt string, chat messages)

        """
        if not self.cluster_info:
            msg = "Must call fit_cluster_labels() first"
            raise ValueError(msg)

        clusters_list = list(self.cluster_info.items())
        top_clusters = clusters_list[:top_k_clusters]

        cluster_contexts = "\n".join(
            f"  Cluster {cid}: '{info.get('generated_label', 'unknown')}' "
            f"(size: {info.get('cluster_size', '?')} docs)"
            for cid, info in top_clusters
        )

        prompt = f"""You are classifying a {self.domain} into one of the available document types.

Query/Document:
---
{query_text[:1000]}
---

Available Document Types:
{cluster_contexts}

Based on the content of the query/document above, which document type does it most closely match?

Return ONLY the cluster number (e.g., "Cluster 3") or "Uncategorized" if none match clearly."""

        messages = [
            {
                "role": "system",
                "content": f"You are a {self.domain} classification expert.",
            },
            {"role": "user", "content": prompt},
        ]

        return prompt, messages

    def match_query_to_cluster(self, query: str):
        """Match a single query to the best matching cluster.

        Args:
            query: Document text or description to classify

        Returns:
            Tuple of (cluster_id, confidence_score)
            Returns (None, 0.0) if Uncategorized or no match found

        """
        _prompt, messages = self.build_prompt_for_query(query, top_k_clusters=5)

        for attempt in range(self.max_retries):
            try:
                response = requests.post(
                    f"{self.ollama_base}/api/chat",
                    json={
                        "model": self.ollama_model,
                        "messages": messages,
                        "stream": False,
                        "keep_alive": "30m",
                    },
                    timeout=self.timeout,
                )

                if response.status_code == 200:
                    result = response.json()
                    llm_output = str(
                        result.get("message", {}).get("content", ""),
                    ).strip()

                    parsed_id = self._parse_cluster_response(llm_output)

                    if parsed_id is None and "uncategorized" in llm_output.lower():
                        return None, 0.0

                    if parsed_id is not None and parsed_id in self.cluster_info:
                        return int(parsed_id), 0.9

                    print(f"Could not parse valid cluster ID from: {llm_output[:100]}")

                else:
                    print(f"LLM API returned status {response.status_code}")

            except Exception as e:
                print(f"Attempt {attempt+1} failed: {e}")

            if attempt < self.max_retries - 1:
                time.sleep(3)

        return None, 0.0

    def _parse_cluster_response(self, response: str):
        """Parse cluster ID from LLM response.

        Handles formats like:
        - "Cluster 3"
        - "3"
        - "uncategorized" (returns None)
        """
        cleaned = response.lower().strip()

        if "uncategorized" in cleaned:
            return None

        match = re.search(r"cluster\s*(\d+)", cleaned)
        if match:
            return int(match.group(1))

        numbers = re.findall(r"\d+", cleaned)
        if len(numbers) == 1 and len(cleaned.split()) < 5:
            return int(numbers[0])

        return None

    def match_queries(
        self,
        queries,
        text_column=None,
        progress_bar: bool = True,
    ):
        """Match multiple queries to clusters.

        Args:
            queries: List of document queries/texts
            text_column: Optional column name if input is DataFrame
            progress_bar: Show progress indicator

        Returns:
            DataFrame with query and predicted cluster_id

        """
        results = []

        for i, query in enumerate(queries):
            if text_column:
                if isinstance(query, pd.Series):
                    query_text = str(query.get(text_column, ""))
                else:
                    query_text = str(query)
            else:
                query_text = str(query)

            cluster_id, confidence = self.match_query_to_cluster(query_text)

            results.append(
                {
                    "query": (
                        query_text[:200] + "..."
                        if len(query_text) > 200
                        else query_text
                    ),
                    "cluster_id": cluster_id,
                    "confidence": confidence,
                },
            )

            if progress_bar and (i + 1) % 10 == 0:
                print(f"Matched {i+1}/{len(queries)} queries...")

        return pd.DataFrame(results)

    def evaluate(
        self,
        df: pd.DataFrame,
        predicted_cluster_col: str = "cluster_id",
        true_cluster_col: str = "_cluster",
    ):
        """Evaluate query matching performance.

        Args:
            df: DataFrame with predictions and ground truth
            predicted_cluster_col: Column name for predicted cluster IDs
            true_cluster_col: Column name for ground truth cluster IDs

        Returns:
            Dict with accuracy, precision_weighted, recall_weighted, f1_weighted metrics

        """
        from sklearn.metrics import (
            accuracy_score,
            f1_score,
            precision_score,
            recall_score,
        )

        df_clean = df[[predicted_cluster_col, true_cluster_col]].dropna()

        if len(df_clean) < 10:
            return {
                "accuracy": 0.0,
                "precision_weighted": 0.0,
                "recall_weighted": 0.0,
                "f1_weighted": 0.0,
                "n_samples": len(df_clean),
                "message": "Too few samples for evaluation",
            }

        y_true = df_clean[true_cluster_col].astype(int)
        y_pred = df_clean[predicted_cluster_col].astype(int)

        return {
            "accuracy": accuracy_score(y_true, y_pred),
            "precision_weighted": precision_score(
                y_true,
                y_pred,
                average="weighted",
                zero_division=0,
            ),
            "recall_weighted": recall_score(
                y_true,
                y_pred,
                average="weighted",
                zero_division=0,
            ),
            "f1_weighted": f1_score(
                y_true,
                y_pred,
                average="weighted",
                zero_division=0,
            ),
            "n_samples": len(df_clean),
        }
