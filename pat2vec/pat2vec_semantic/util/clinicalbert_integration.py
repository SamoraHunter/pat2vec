"""ClinicalBERT integration utilities for document retrieval system."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from typing import Any

import numpy as np

logger = logging.getLogger(__name__)


class ClinicalBERTModelLoader:
    """ClinicalBERT-based model loader with ModelLoader-compatible interface.

    ClinicalBERT outputs 768-dimensional embeddings (vs 384 for MiniLM).
    Uses HuggingFace transformers directly instead of sentence-transformers.
    """

    def __init__(
        self,
        model_path: str = "./pat2vec/models/ClinicalBERT",
        force_cpu: bool = True,
    ):
        if force_cpu:
            os.environ["CUDA_VISIBLE_DEVICES"] = ""

        from transformers import AutoModel, AutoTokenizer

        self.model_name = "ClinicalBERT"
        self.model_path = model_path
        self.tokenizer = AutoTokenizer.from_pretrained(model_path)
        self.model = AutoModel.from_pretrained(model_path)
        self.embedding_dimension = 768
        self.device = "cpu"
        self.force_cpu = force_cpu

    def encode_documents(
        self,
        texts: list[str],
        batch_size: int = 32,
        **kwargs: Any,
    ) -> np.ndarray:
        """Encode a list of document texts into embeddings."""
        import torch

        all_embeddings = []

        for i in range(0, len(texts), batch_size):
            batch = texts[i : i + batch_size]
            inputs = self.tokenizer(
                batch,
                padding=True,
                truncation=True,
                return_tensors="pt",
                max_length=512,
            )

            with torch.no_grad():
                outputs = self.model(**inputs)

            batch_emb = outputs.last_hidden_state[:, 0, :].numpy()
            all_embeddings.append(batch_emb.astype("float32"))

        if not all_embeddings:
            return np.empty((0, 768), dtype="float32")

        embeddings = np.vstack(all_embeddings)
        logger.info(f"Encoded {len(texts):,} documents -> {embeddings.shape}")
        return embeddings

    def encode_queries(self, queries: str | list[str]) -> np.ndarray:
        """Encode query text(s) into embedding(s)."""
        if isinstance(queries, str):
            queries = [queries]
        return self.encode_documents(queries, batch_size=1)

    def get_version_hash(self) -> str:
        """Generate version hash for model identification."""
        model_info = {
            "model_name": self.model_name,
            "embedding_dimension": self.embedding_dimension,
            "device": str(self.device),
            "model_path": self.model_path or "unknown",
        }
        data_str = json.dumps(model_info, sort_keys=True)
        return hashlib.sha256(data_str.encode()).hexdigest()[:16]

    def get_model_metadata(self) -> dict[str, Any]:
        """Get model metadata for storage in index."""
        return {
            "model_name": self.model_name,
            "model_path": self.model_path or "unknown",
            "embedding_dimension": str(self.embedding_dimension),
            "device": self.device,
            "version_hash": self.get_version_hash(),
        }


def test_clinicalbert():
    """Quick test of ClinicalBERT encoding functionality."""
    loader = ClinicalBERTModelLoader()

    docs = [
        "Patient admitted with acute chest pain and shortness of breath",
        "History of coronary artery disease treated with stents",
        "Post-operative care instructions for cardiac surgery patient",
    ]

    embeddings = loader.encode_documents(docs)
    print(f"✓ Encoded {len(docs)} documents")
    print(f"  - Shape: {embeddings.shape}")
    print(f"  - Dimension: {embeddings.shape[1]}")

    queries = ["cardiovascular symptoms", "diabetes management"]
    query_embs = loader.encode_queries(queries)
    print(f"\n✓ Encoded {len(queries)} queries")
    print(f"  - Shape: {query_embs.shape}")

    q_emb = loader.encode_queries("heart disease")[0]
    d1_emb = loader.encode_documents(["patient with cardiovascular issues"])[0]
    d2_emb = loader.encode_documents(["diabetes follow-up notes"])[0]

    def cosine_sim(a: np.ndarray, b: np.ndarray) -> float:
        return float(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b)))

    sim1 = cosine_sim(q_emb, d1_emb)
    sim2 = cosine_sim(q_emb, d2_emb)

    print("\n✓ Similarity scores:")
    print(f"  - 'heart disease' vs 'cardiovascular': {sim1:.4f}")
    print(f"  - 'heart disease' vs 'diabetes': {sim2:.4f}")

    return loader


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    test_clinicalbert()
