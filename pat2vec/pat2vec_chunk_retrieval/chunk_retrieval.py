"""Chunk-level semantic retrieval for evidence extraction from long documents."""

import os
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


class ChunkRetriever:
    """Retrieve relevant chunks from long documents using semantic search.

    Splits long documents into overlapping chunks, embeds them, and retrieves
    the most relevant passages matching a query. Enables highlight of specific
    evidence sections.
    """

    def __init__(
        self,
        model_name: str = "all-MiniLM-L6-v2",
        chunk_size: int = 500,
        overlap: int = 100,
    ):
        """Initialize chunk retriever.

        Args:
            model_name: Sentence-transformers model for chunk embeddings.
            chunk_size: Maximum characters per chunk (default 500).
            overlap: Characters of overlap between chunks (default 100).

        """
        from sentence_transformers import SentenceTransformer

        self.model_name = model_name
        self.chunk_size = chunk_size
        self.overlap = overlap

        os.environ["CUDA_VISIBLE_DEVICES"] = ""

        # Check local models first, don't download from HuggingFace
        project_root = Path.cwd()
        local_model_path = project_root / "models" / model_name

        if not (local_model_path.exists() and local_model_path.is_dir()):
            # Try one dir up
            parent_models = project_root.parent / "models" / model_name
            if not (parent_models.exists() and parent_models.is_dir()):
                # Try two dirs up
                root_models = project_root.parent.parent / "models" / model_name
                if not (root_models.exists() and root_models.is_dir()):
                    error_msg = (
                        f"Model not found locally: {model_name}. "
                        f"Searched: models/{model_name}, "
                        f"{project_root.parent}/models/{model_name}, "
                        f"{project_root.parent.parent}/models/{model_name}"
                    )
                    if os.environ.get("PYTEST_CURRENT_TEST"):
                        error_msg += (
                            "\nModel downloads are disabled during testing. "
                            "Use @mock.patch('sentence_transformers.SentenceTransformer') to test."
                        )
                    raise FileNotFoundError(error_msg)
                model_path = str(root_models)
            else:
                model_path = str(parent_models)
        else:
            model_path = str(local_model_path)

        self.model = SentenceTransformer(model_path)

    def split_into_chunks(
        self,
        text: str,
        chunk_size: int | None = None,
        overlap: int | None = None,
    ) -> list[dict[str, Any]]:
        """Split text into overlapping chunks.

        Args:
            text: Input text to chunk.
            chunk_size: Override default chunk size.
            overlap: Override default overlap.

        Returns:
            List of dicts with 'chunk_text', 'start_char', 'end_char'.

        """
        if chunk_size is None:
            chunk_size = self.chunk_size
        if overlap is None:
            overlap = self.overlap

        chunks = []
        start = 0
        text_len = len(text)

        while start < text_len:
            end = start + chunk_size
            chunk_text = text[start:end]

            chunks.append(
                {
                    "chunk_text": chunk_text,
                    "start_char": start,
                    "end_char": min(end, text_len),
                },
            )

            start += chunk_size - overlap

        return chunks

    def search_chunks(
        self,
        documents_df: pd.DataFrame,
        query: str,
        text_column: str = "body_analysed",
        top_k_per_doc: int = 5,
    ) -> pd.DataFrame:
        """Search for relevant chunks across documents.

        Args:
            documents_df: Document DataFrame with text column.
            query: Search query.
            text_column: Column containing document text.
            top_k_per_doc: Number of top chunks to return per document.

        Returns:
            DataFrame with columns:
                - document_id, chunk_text, start_char, end_char,
                  similarity, along with original doc metadata

        """
        all_chunks = []

        for _, doc in documents_df.iterrows():
            text = str(doc[text_column])
            chunks = self.split_into_chunks(text)

            if not chunks:
                continue

            chunk_embeddings = self.model.encode(
                [c["chunk_text"] for c in chunks],
                show_progress_bar=False,
                convert_to_numpy=True,
            ).astype(np.float32)

            query_embedding = self.model.encode(
                [query],
                convert_to_numpy=True,
            ).astype(
                np.float32,
            )[0]

            similarities = self._cosine_similarity(query_embedding, chunk_embeddings)

            for _, (chunk, sim) in enumerate(zip(chunks, similarities, strict=True)):
                result = {
                    "document_id": doc.get("_id") or doc.get("document_guid"),
                    "client_idcode": doc.get("client_idcode"),
                    "chunk_text": chunk["chunk_text"],
                    "start_char": chunk["start_char"],
                    "end_char": chunk["end_char"],
                    "similarity": float(sim),
                }

                for col in documents_df.columns:
                    if col not in result:
                        result[col] = doc.get(col)

                all_chunks.append(result)

        chunks_df = pd.DataFrame(all_chunks)

        if chunks_df.empty:
            return chunks_df

        return (
            chunks_df.groupby("document_id")
            .apply(lambda g: g.nlargest(top_k_per_doc, "similarity"))
            .reset_index(drop=True)
        )

    def extract_evidence(
        self,
        documents_df: pd.DataFrame,
        query: str,
        text_column: str = "body_analysed",
        threshold: float = 0.5,
    ) -> list[dict[str, Any]]:
        """Extract highly relevant passages for a query.

        Args:
            documents_df: Document DataFrame.
            query: Search query.
            text_column: Document text column.
            threshold: Minimum similarity score to include passage.

        Returns:
            List of dicts with document info and matching passages.

        """
        chunks_df = self.search_chunks(
            documents_df,
            query,
            text_column,
            top_k_per_doc=10,
        )

        if chunks_df.empty:
            return []

        high_sim = chunks_df[chunks_df["similarity"] >= threshold]

        evidence_list = []

        for doc_id in high_sim["document_id"].unique():
            doc_chunks = high_sim[high_sim["document_id"] == doc_id].nlargest(
                5,
                "similarity",
            )

            passages = []
            for _, chunk in doc_chunks.iterrows():
                passages.append(
                    {
                        "text": chunk["chunk_text"],
                        "start_char": int(chunk.get("start_char", 0)),
                        "score": float(chunk["similarity"]),
                    },
                )

            evidence_list.append(
                {
                    "document_id": doc_id,
                    "client_idcode": high_sim.iloc[0].get("client_idcode"),
                    "passages": passages,
                    "max_score": max(p["score"] for p in passages),
                },
            )

        return evidence_list

    def _cosine_similarity(
        self,
        query_vec: np.ndarray,
        corpus_matrix: np.ndarray,
    ) -> np.ndarray:
        """Compute cosine similarity."""
        query_norm = query_vec / (np.linalg.norm(query_vec) + 1e-8)
        corpus_norm = corpus_matrix / (
            np.linalg.norm(corpus_matrix, axis=1, keepdims=True) + 1e-8
        )

        return np.dot(corpus_norm, query_norm).astype(np.float32)
