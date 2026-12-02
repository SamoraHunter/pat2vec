"""LLM-based cluster labeling with configurable sampling."""

import time

import numpy as np
import pandas as pd


class LLMLabeler:
    """Label clusters using LLM with configurable sampling."""

    def __init__(self, config=None):
        self.config = config or {}
        if not isinstance(self.config, dict):
            self.config = config.to_dict() if hasattr(config, "to_dict") else {}

        self.ollama_url = self.config.get("ollama_url", "http://localhost:11434")
        self.ollama_model = self.config.get("ollama_model", "gemma2:latest")
        self.samples_per_cluster = self.config.get("samples_per_cluster", 10)
        self.max_samples_total = self.config.get("max_samples_total", 500)
        self.sampling_strategy = self.config.get("sampling_strategy", "random")
        self._warmup_complete = False

    def _warmup_ollama(self) -> bool:
        """Warm up Ollama with progressive health checks.

        Implements a 4-tier health check hierarchy:
        1. Liveness probe - basic TCP connectivity
        2. Readiness probe - version verification
        3. Model availability - check if target model is available
        4. Inference test - end-to-end ping request

        Waits up to 5 minutes for Ollama to be fully operational.

        Returns:
            True if Ollama passes all checks, False otherwise

        """
        import requests

        max_wait_seconds = 300
        check_interval = 5
        elapsed = 0
        target_model = self.ollama_model or "qwen3-coder-256k:latest"

        while elapsed < max_wait_seconds:
            try:
                # Tier 1: Liveness probe - basic connectivity (GET /)
                r = requests.get(f"{self.ollama_url}/", timeout=3)
                r.raise_for_status()
                print("Tier 1: Ollama liveness check passed")

                # Tier 2: Readiness probe - version verification (GET /api/version)
                r = requests.get(f"{self.ollama_url}/api/version", timeout=5)
                r.raise_for_status()
                version_data = r.json()
                print(f"Tier 2: Ollama v{version_data.get('version')} ready")

                # Tier 3: Model availability check
                available_models = self._get_available_models(
                    requests,
                    f"{self.ollama_url}/api/tags",
                )
                if not available_models:
                    msg = "No models available in Ollama"
                    raise Exception(msg)

                # Check if target model is available (exact match or prefix)
                matched_models = [
                    m
                    for m in available_models
                    if target_model.replace(":latest", "") in m
                ]
                if not matched_models:
                    print(
                        f"Warning: Target model '{target_model}' not found, but models are available: {available_models[:3]}",
                    )

                print(f"Tier 3: Model check passed ({len(available_models)} models)")

                # Tier 4: Inference test - minimal prompt generation
                self._test_inference(requests)
                print("Tier 4: Inference test completed")

                self._warmup_complete = True
                return True

            except Exception:
                elapsed += check_interval
                if elapsed < max_wait_seconds:
                    time.sleep(check_interval)

        print(f"Warning: Ollama warmup failed after {max_wait_seconds}s")
        return False

    def _get_available_models(self, requests, url: str) -> list[str]:
        """Get list of available model names from /api/tags endpoint."""
        r = requests.get(url, timeout=5)
        r.raise_for_status()
        data = r.json()
        models = data.get("models", [])
        return [m.get("name", "") for m in models if isinstance(m, dict)]

    def _test_inference(self, requests) -> None:
        """Test end-to-end inference with minimal prompt."""
        payload = {
            "model": self.ollama_model,
            "prompt": "ping",
            "stream": False,
        }
        r = requests.post(
            f"{self.ollama_url}/api/generate",
            headers={"Content-Type": "application/json"},
            json=payload,
            timeout=30,
        )
        r.raise_for_status()
        result = r.json()
        if not result.get("done", False):
            msg = "Inference did not complete"
            raise Exception(msg)

    def _sample_documents(
        self,
        cluster_df: pd.DataFrame,
        n_samples: int,
        embeddings: np.ndarray | None = None,
    ) -> pd.DataFrame:
        """Sample documents using configured strategy.

        Args:
            cluster_df: DataFrame with cluster documents
            n_samples: Number of samples to draw
            embeddings: Optional embeddings array for distance-based sampling

        Returns:
            Sampled DataFrame

        Supported strategies:
            - random: Random sampling from cluster
            - centroid_distance: Documents closest to centroid
            - mixed: 50% random + 50% nearest to centroid

        """
        from sklearn.metrics.pairwise import cosine_similarity

        n_docs = len(cluster_df)

        if n_docs <= n_samples:
            return cluster_df

        if self.sampling_strategy == "random":
            return cluster_df.sample(n=n_samples, random_state=42)

        if self.sampling_strategy == "centroid_distance" and embeddings is not None:
            # Sample documents closest to centroid
            cluster_indices = cluster_df.index.tolist()
            cluster_embeddings = embeddings[cluster_indices]

            centroid = np.mean(cluster_embeddings, axis=0).reshape(1, -1)
            similarities = cosine_similarity(cluster_embeddings, centroid).flatten()

            sorted_indices = np.argsort(similarities)[::-1]
            top_n_indices = [cluster_indices[i] for i in sorted_indices[:n_samples]]
            return cluster_df.loc[top_n_indices]

        if self.sampling_strategy == "mixed" and embeddings is not None:
            # Mixed: 50% random + 50% nearest to centroid
            n_centroid = max(1, n_samples // 2)
            n_random = n_samples - n_centroid

            cluster_indices = cluster_df.index.tolist()
            cluster_embeddings = embeddings[cluster_indices]

            centroid = np.mean(cluster_embeddings, axis=0).reshape(1, -1)
            similarities = cosine_similarity(cluster_embeddings, centroid).flatten()

            # Get indices sorted by similarity (closest first)
            sorted_indices = list(np.argsort(similarities)[::-1])

            # Take n_centroid closest to centroid
            centroid_indices = [cluster_indices[i] for i in sorted_indices[:n_centroid]]

            # Remaining documents for random sampling
            remaining_indices = [
                idx for idx in cluster_indices if idx not in set(centroid_indices)
            ]

            if len(remaining_indices) > n_random:
                random_indices = np.random.choice(
                    remaining_indices,
                    size=n_random,
                    replace=False,
                ).tolist()
            else:
                random_indices = remaining_indices

            mixed_indices = centroid_indices + random_indices
            return cluster_df.loc[mixed_indices]

        if self.sampling_strategy == "diverse":
            if embeddings is not None and len(cluster_df) > n_samples * 2:
                cluster_indices = cluster_df.index.tolist()
                cluster_embeddings = embeddings[cluster_indices]

                selected_indices = []
                remaining = list(range(len(cluster_indices)))

                for _ in range(min(n_samples, len(remaining))):
                    if not remaining:
                        break

                    if not selected_indices:
                        current_idx = np.random.choice(remaining)
                    else:
                        selected_embs = cluster_embeddings[selected_indices]
                        remaining_embs = cluster_embeddings[remaining]

                        similarities = cosine_similarity(
                            remaining_embs,
                            selected_embs,
                        ).max(axis=1)

                        prob_weights = 1 / (similarities + 0.01)
                        prob_weights /= prob_weights.sum()

                        current_idx = np.random.choice(remaining, p=prob_weights)

                    selected_indices.append(current_idx)
                    remaining.remove(current_idx)

                selected_actual_indices = [cluster_indices[i] for i in selected_indices]
                return cluster_df.loc[selected_actual_indices]

        print("Warning: Could not use diverse sampling, falling back to random")
        return (
            cluster_df.sample(n=n_samples, random_state=42)
            if len(cluster_df) > n_samples
            else cluster_df.sample(n=len(cluster_df), random_state=42)
        )

    def label_clusters(
        self,
        documents_df: pd.DataFrame,
        cluster_labels: np.ndarray,
        text_column: str = "body_analysed",
        desc_column: str = "document_description",
        embeddings: np.ndarray | None = None,
    ) -> dict:
        """Label clusters using LLM sampling.

        Args:
            documents_df: Document DataFrame
            cluster_labels: Cluster labels array
            text_column: Column with document text
            desc_column: Column with ground truth descriptions (for comparison)

        Returns:
            Dict mapping cluster_id to label info

        """
        from .preprocessing import normalize_document_description

        unique_clusters = sorted(np.unique(cluster_labels))

        cluster_samples = {}
        for cluster_id in unique_clusters:
            if cluster_id == -1:
                continue

            mask = cluster_labels == cluster_id
            cluster_docs = documents_df[mask]

            if len(cluster_docs) == 0:
                cluster_samples[int(cluster_id)] = {
                    "size": 0,
                    "n_sampled": 0,
                    "sampling_method": self.sampling_strategy,
                    "samples": [],
                    "representative_text": "",
                }
                continue

            n_samples = min(
                self.samples_per_cluster,
                len(cluster_docs),
                self.max_samples_total,
            )

            try:
                samples = self._sample_documents(
                    cluster_docs,
                    n_samples,
                    embeddings=embeddings,
                )

                sample_texts = []
                for _, row in samples.iterrows():
                    text = str(row.get(text_column, ""))
                    desc = normalize_document_description(str(row.get(desc_column, "")))
                    if text and len(text) > 50:
                        sample_texts.append(
                            {
                                "text": text[:1000],
                                "true_label": desc,
                            },
                        )

                cluster_samples[int(cluster_id)] = {
                    "size": len(cluster_docs),
                    "n_sampled": len(sample_texts),
                    "sampling_method": self.sampling_strategy,
                    "samples": sample_texts,
                    "representative_text": (
                        str(cluster_docs.iloc[0].get(text_column, ""))[:500]
                        if len(cluster_docs) > 0
                        else ""
                    ),
                }
            except (IndexError, KeyError):
                cluster_samples[int(cluster_id)] = {
                    "size": len(cluster_docs),
                    "n_sampled": 0,
                    "sampling_method": self.sampling_strategy,
                    "samples": [],
                    "representative_text": "",
                }

        return cluster_samples

    def _call_ollama(self, prompt: str) -> str:
        """Call Ollama API to generate a label.

        Args:
            prompt: The prompt to send to Ollama

        Returns:
            Generated label text

        """
        import json

        import requests

        payload = {
            "model": self.ollama_model,
            "prompt": prompt,
            "stream": False,
        }

        response = requests.post(
            f"{self.ollama_url}/api/generate",
            headers={"Content-Type": "application/json"},
            data=json.dumps(payload),
            timeout=300,
        )
        response.raise_for_status()
        result = response.json()
        return result.get("response", "")

    def generate_cluster_labels(
        self,
        cluster_samples: dict,
        top_k: int = 1,
        use_llm: bool = False,
        warmup_ollama: bool = True,
    ) -> dict:
        """Generate labels for clusters using LLM.

        Args:
            cluster_samples: Dict from label_clusters()
            top_k: Number of top candidate labels to return
            use_llm: If True, call Ollama API for automatic labeling

        Returns:
            Dict mapping cluster_id to predicted label info

        """
        cluster_labels = {}

        for cluster_id, info in cluster_samples.items():
            samples = info.get("samples", [])

            if not samples:
                continue

            true_labels = [s.get("true_label", "unknown") for s in samples]
            unique_true_labels = list(set(true_labels))

            from collections import Counter

            label_counts = Counter(true_labels)

            top_k_labels = label_counts.most_common(top_k)
            primary_label = top_k_labels[0][0] if top_k_labels else "uncategorized"

            confidence = top_k_labels[0][1] / len(true_labels) if true_labels else 0.0

            generated_label = primary_label
            using_llm = False

            if use_llm and self.ollama_url:
                if not self._warmup_complete:
                    print(f"Warming up Ollama at {self.ollama_url}...")
                    self._warmup_ollama()
                try:
                    prompt = self._build_cluster_prompt(samples, unique_true_labels)
                    llm_response = self._call_ollama(prompt)
                    generated_label = self._parse_llm_response(llm_response)
                    using_llm = True
                except Exception as e:
                    print(f"Warning: LLM labeling failed for cluster {cluster_id}: {e}")
                    print("Falling back to majority vote")

            cluster_labels[int(cluster_id)] = {
                "generated_label": generated_label,
                "sample_labels": unique_true_labels,
                "label_distribution": dict(label_counts),
                "n_samples": len(samples),
                "confidence": confidence,
                "top_k_candidates": [
                    {"label": label, "count": count} for label, count in top_k_labels
                ],
                "llm_used": using_llm,
            }

        return cluster_labels

    def _build_cluster_prompt(
        self,
        samples: list[dict],
        unique_labels: list[str],
    ) -> str:
        """Build a prompt for LLM to generate a cluster label.

        Args:
            samples: List of sample documents with text and labels
            unique_labels: List of unique true labels in the cluster

        Returns:
            Formatted prompt string

        """
        sample_texts = []
        for s in samples[:10]:
            text = s.get("text", "")[:500]
            label = s.get("true_label", "unknown")
            sample_texts.append(f"- [{label}] {text}")

        samples_str = "\n".join(sample_texts)
        unique_labels_str = ", ".join(unique_labels)

        return f"""You are analyzing a cluster of medical documents. Here are some examples from the cluster:

{samples_str}

The documents in this cluster appear to belong to one or more of these categories: {unique_labels_str}

Based on the content shown, provide a single brief label (3-5 words) that best describes what this cluster represents.

Label:"""

    def _parse_llm_response(self, response: str) -> str:
        """Parse LLM response to extract the label.

        Args:
            response: Raw response from Ollama

        Returns:
            Cleaned label string

        """
        lines = response.strip().split("\n")
        for line in lines:
            line = line.strip()
            if line and not line.startswith("Based on") and not line.startswith("This"):
                label = line.replace("'", "").replace('"', "").strip()
                if len(label.split()) <= 10:
                    return label
        return response.strip()[:100]
