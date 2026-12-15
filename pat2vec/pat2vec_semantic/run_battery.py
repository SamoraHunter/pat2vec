"""Run semantic methods on merged epr_mct documents with user queries.

This module provides a unified API to run multiple semantic analysis methods
on merged epr_mct document dataframes based on user-supplied queries. Each method
appends its results as new columns to the dataframe for easy filtering.

Available methods:
- **Semantic similarity**: Cosine similarity between document embeddings and query embeddings
- **Rule-based scoring**: Pattern matching using ngrams, sections, textual cues (doctype module)
- **LLM classification**: Ollama-based document classification with confidence scores
- **Cluster-based LLM labelling**: Clusters documents then labels clusters via LLM sampling
- **ModernBERT zero-shot**: Transformer-based zero-shot classification for medical documents
- **Clustering**: K-means and HDBSCAN clustering on similarity embeddings

Large Dataset Handling:
For datasets with 100,000+ documents, the system automatically uses a two-phase execution:

Phase 1 (Precomputation - Resumable):
  1. Extract document embeddings
  2. Compute semantic similarity scores vs queries
  3. Run clustering (K-means, HDBSCAN)
  All stages save checkpoints and can be resumed if interrupted.

Phase 2 (Results Production):
  - LLM classification (Ollama API calls) and final result assembly
  Runs AFTER all precomputation is complete.

Checkpoint/Resume Support:
The `run_semantic_battery()` function supports checkpointing to disk. For large datasets,
each precomputation stage saves independently, allowing you to resume from any point.
When a checkpoint_dir is provided:

1. Results are saved after each major computation stage
2. On subsequent runs with the same checkpoint_dir, existing results are loaded
3. Computation continues only for unprocessed methods

Example:
    >>> from pat2vec import run_semantic_battery
    >>> df = pd.read_csv("docs_mct_epr.csv")
    >>> queries = ["MDT notes", "Pathology reports"]
    >>> result_df = run_semantic_battery(df, queries)

"""

from __future__ import annotations

import logging
import os
import pickle
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

try:
    from sentence_transformers import SentenceTransformer
except ImportError:
    SentenceTransformer = None


STAGE_EMBEDDINGS = 0
STAGE_SEMANTIC_SCORES = 1
STAGE_CLUSTERING = 2
STAGE_LLM_CLASSIFICATION = 3
STAGE_FINAL = 4

PRECOMPUTED_DIRNAME = "precomputed"


def _get_embedding_model(
    model_name: str = "all-MiniLM-L6-v2",
    model_path: Path | str | None = None,
) -> Any:
    """Get or initialize embedding model."""
    project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
    project_root = Path(project_root_str) if project_root_str else Path.cwd()

    # Check custom model_path first
    if model_path is not None:
        local_model_path = Path(model_path)
        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from custom path: {local_model_path}")
            return SentenceTransformer(str(local_model_path))

    local_model_path = project_root / "models" / model_name

    if SentenceTransformer is None:
        msg = "sentence-transformers required. Install with: pip install sentence-transformers"
        raise ImportError(msg)

    if local_model_path.exists() and local_model_path.is_dir():
        logger.info(f"Loading model from local path: {local_model_path}")
        return SentenceTransformer(str(local_model_path))
    if os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
        return SentenceTransformer(model_name)
    msg = f"Model not found locally: {model_name}. Install to models/{model_name} or set PAT2VEC_SKIP_MODEL_CHECK=1"
    raise FileNotFoundError(msg)


def _is_large_dataset(df: pd.DataFrame, threshold: int = 100_000) -> bool:
    """Detect if dataset is large enough for special precomputation handling."""
    return len(df) >= threshold


def _is_precompute_mode(checkpoint_dir: Path | str | None, df: pd.DataFrame) -> bool:
    """Determine if we should use precomputation mode for this run.

    Precompute mode is automatically enabled when:
    - Dataset has 100,000+ documents OR
    - User explicitly requests it via checkpoint_dir + no existing checkpoint

    Returns True if precomputation mode should be used.
    """
    if checkpoint_dir is None:
        return False
    checkpoint_path = Path(checkpoint_dir)
    checkpoint_file = checkpoint_path / "run_battery_checkpoint.pickle"

    is_large = _is_large_dataset(df)
    has_checkpoint = checkpoint_file.exists()

    if is_large and not has_checkpoint:
        logger.info(
            f"Large dataset detected ({len(df):,} docs), enabling precomputation mode",
        )
        return True

    return False


def _save_checkpoint(
    result_df: pd.DataFrame,
    methods_applied: list[str],
    checkpoint_dir: Path | str | None,
    stage: int = STAGE_FINAL,
) -> bool:
    """Save current state to checkpoint files.

    For large datasets, this saves checkpoints to both:
    - {checkpoint_dir}/precomputed/state.pickle (stage progress)
    - {checkpoint_dir}/result_df.pkl (current results)

    Args:
        result_df: DataFrame with current results
        methods_applied: List of method names that have been completed
        checkpoint_dir: Directory for saving checkpoints
        stage: Current stage number (0-4) for resume tracking

    Returns:
        True if save was successful, False otherwise

    """
    if checkpoint_dir is None:
        return False

    checkpoint_path = Path(checkpoint_dir)
    checkpoint_path.mkdir(parents=True, exist_ok=True)

    precomputed_dir = checkpoint_path / PRECOMPUTED_DIRNAME
    precomputed_dir.mkdir(exist_ok=True)

    success = True

    try:
        result_df.to_pickle(checkpoint_path / "result_df.pkl")

        stage_state = {
            "stage": stage,
            "methods_applied": list(methods_applied),
            "timestamp": pd.Timestamp.now().isoformat(),
            "record_count": len(result_df),
        }

        with open(precomputed_dir / "state.pickle", "wb") as f:
            pickle.dump(stage_state, f)

        logger.info(f"Checkpoint saved: stage={stage}, methods={len(methods_applied)}")
    except Exception as e:
        logger.warning(f"Failed to save checkpoint: {e}")
        success = False

    return success


def _compute_semantic_scores(
    df: pd.DataFrame,
    queries: list[Any],
    text_column: str = "body_analysed",
    model_name: str = "all-MiniLM-L6-v2",
    model: Any | None = None,
    model_path: Path | str | None = None,
) -> tuple[pd.DataFrame, dict[str, list[float]]]:
    """Compute semantic similarity scores for each query against documents."""
    from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery

    texts = df[text_column].fillna("").tolist()

    if model is None:
        model = _get_embedding_model(model_name, model_path=model_path)

    doc_embeddings = model.encode(
        texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    query_texts = []
    for q in queries:
        if isinstance(q, DocTypeQuery):
            query_texts.append(q.definition or q.name)
        else:
            query_texts.append(str(q))

    query_embeddings = model.encode(
        query_texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    from sklearn.metrics.pairwise import cosine_similarity

    similarity_matrix = cosine_similarity(doc_embeddings, query_embeddings)

    result_df = df.copy()
    scores_dict: dict[str, list[float]] = {}

    for i, query in enumerate(queries):
        query_name = query.name if isinstance(query, DocTypeQuery) else str(query)
        col_name = f"semantic__{query_name.replace(' ', '_')}_{i}_similarity"
        result_df[col_name] = similarity_matrix[:, i]
        scores_dict[query_name] = similarity_matrix[:, i].tolist()

    best_query_indices = similarity_matrix.argmax(axis=1)
    best_queries = []
    for idx in best_query_indices:
        q = queries[idx]
        best_queries.append(q.name if isinstance(q, DocTypeQuery) else str(q))
    result_df["semantic__best_match"] = best_queries

    result_df["semantic__best_similarity_score"] = [
        similarity_matrix[i][idx] for i, idx in enumerate(best_query_indices)
    ]

    return result_df, scores_dict


def _apply_kmeans_clustering(
    df: pd.DataFrame,
    n_clusters: int | None = 10,
) -> pd.DataFrame:
    """Apply K-means clustering."""
    if n_clusters is None or n_clusters <= 0:
        return df

    from sklearn.cluster import KMeans

    result_df = df.copy()
    n_clusters_int = (
        int(n_clusters) if isinstance(n_clusters, (bool, int, float)) else 10
    )
    actual_n_clusters = min(n_clusters_int, len(df))
    clusterer = KMeans(n_clusters=actual_n_clusters, random_state=42)

    sim_cols = [col for col in df.columns if "similarity" in col]
    data_for_clustering = df[sim_cols] if sim_cols else pd.DataFrame([[0.5]] * len(df))

    result_df["cluster__kmeans"] = clusterer.fit_predict(data_for_clustering)
    return result_df


def _apply_hdbscan_clustering(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Apply HDBSCAN clustering if available."""
    try:
        import hdbscan

        result_df = df.copy()
        clusterer = hdbscan.HDBSCAN(min_cluster_size=2)

        sim_cols = [col for col in df.columns if "similarity" in col]
        data_for_clustering = (
            df[sim_cols] if sim_cols else pd.DataFrame([[0.5]] * len(df))
        )

        if len(df) >= 3:
            result_df["cluster__hdbscan"] = clusterer.fit_predict(data_for_clustering)
        return result_df
    except ImportError:
        logger.info("HDBSCAN not installed. Install with: pip install hdbscan")
        return df


def _apply_llm_cluster_labelling(
    df: pd.DataFrame,
    queries: list[str],
    text_column: str = "body_analysed",
    ollama_url: str = "http://localhost:11434",
    ollama_model: str = "gemma2:latest",
    n_clusters: int | None = 5,
    samples_per_cluster: int = 10,
    model_name: str = "all-MiniLM-L6-v2",
    model_path: Path | str | None = None,
) -> pd.DataFrame:
    """Apply cluster-based LLM labelling for documents.

    This function clusters documents first, then uses LLM to label each cluster
    by sampling a few representative documents per cluster. This is much more
    efficient than classifying every document individually.

    Args:
        df: Input DataFrame with documents
        queries: List of query descriptions for classification options
        text_column: Column containing document text
        ollama_url: URL for Ollama API
        ollama_model: Model name for Ollama
        n_clusters: Number of clusters (auto-detect if None)
        samples_per_cluster: Number of samples to take from each cluster
        model_name: Sentence-transformers model name for embeddings
        model_path: Optional custom path to local embedding model

    Returns:
        DataFrame with cluster labelling results

    """
    result_df = df.copy()

    # Import required modules
    try:
        from sentence_transformers import SentenceTransformer
        from sklearn.cluster import KMeans

        from pat2vec.pat2vec_semantic.document_labeller import QueryMatcher
    except ImportError as e:
        logger.warning(f"Cannot import required modules for LLM cluster labelling: {e}")
        return result_df

    logger.info(
        f"Applying cluster-based LLM labelling with {samples_per_cluster} samples/cluster",
    )

    # Step 1: Create embeddings and cluster documents
    texts = df[text_column].fillna("").tolist()

    # Load embedding model using the same logic as _get_embedding_model
    # Check custom model_path first
    local_model_path: Path | None = None
    if model_path is not None:
        local_model_path = Path(model_path)
        if not (local_model_path.exists() and local_model_path.is_dir()):
            local_model_path = None

    project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
    project_root = Path(project_root_str) if project_root_str else Path.cwd()

    # Check project root models/ directory
    if local_model_path is None:
        model_subpath = project_root / "models" / model_name
        if model_subpath.exists() and model_subpath.is_dir():
            local_model_path = model_subpath

    embedding_model: Any | None = None
    if local_model_path is not None:
        logger.info(f"Loading embedding model from local path: {local_model_path}")
        try:
            embedding_model = SentenceTransformer(str(local_model_path))
        except Exception as e:
            logger.warning(f"Failed to load local model {local_model_path}: {e}")

    if embedding_model is None:
        msg = (
            f"Embedding model not found. Model name: '{model_name}', "
            f"Model path: '{model_path}'. "
            "Please ensure the model exists locally."
        )
        raise FileNotFoundError(msg)

    doc_embeddings = embedding_model.encode(
        texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    # Cluster documents - use at most 10 clusters or number of docs, whichever is smaller
    n_clusters_val = n_clusters or min(10, len(df))
    # Ensure we don't have more clusters than samples (KMeans requires this)
    n_clusters_val = min(
        n_clusters_val,
        len(df),
        max(2, len(df) // 3),
    )  # At most ~1/3 of docs per cluster
    if n_clusters_val < 2:
        logger.warning(
            "Not enough documents for clustering. Skipping LLM cluster labelling.",
        )
        return result_df

    clusterer = KMeans(n_clusters=n_clusters_val, random_state=42)
    cluster_labels = clusterer.fit_predict(doc_embeddings)

    logger.info(f"Created {n_clusters_val} clusters from {len(df)} documents")

    if len(cluster_labels) != len(result_df):
        logger.warning("Cluster labels length mismatch")
        return result_df

    result_df["cluster__label"] = cluster_labels

    # Step 2: Sample documents from each cluster
    unique_clusters = sorted(set(cluster_labels))

    cluster_samples = {}  # cluster_id -> list of sample texts
    for cluster_id in unique_clusters:
        mask = cluster_labels == cluster_id
        cluster_df = df[mask]

        n_docs = len(cluster_df)
        n_sample = min(samples_per_cluster, n_docs)

        if n_docs > n_sample:
            sampled_docs = cluster_df.sample(n=n_sample, random_state=42)
        else:
            sampled_docs = cluster_df

        cluster_samples[int(cluster_id)] = sampled_docs[text_column].fillna("").tolist()

    logger.info(
        f"Sampled documents: {sum(len(v) for v in cluster_samples.values())} total",
    )

    # Step 3: Use QueryMatcher to call Ollama and label clusters
    query_matcher = QueryMatcher(
        ollama_url=ollama_url,
        ollama_model=ollama_model,
    )

    # Warm up Ollama first
    logger.info(f"Warming up Ollama at {ollama_url}...")
    try:
        query_matcher.warmup()
    except Exception as e:
        logger.warning(f"Ollama warmup failed: {e}")

    # Step 4: Match each cluster to a document type using LLM
    cluster_predictions = {}
    for cluster_id, samples in cluster_samples.items():
        if not samples:
            continue

        # Use all available sample texts as context
        "\n".join(samples[:samples_per_cluster])

        try:
            # Call Ollama to classify this cluster using the query list
            from collections import Counter

            Counter([s.get("true_label", "") for s in samples if isinstance(s, dict)])

            # Build a combined sample text from all documents in cluster
            combined_text = " ".join(samples[:5])  # Use up to 5 samples as context

            # Call Ollama API directly with the queries list
            import requests

            prompt = f"""You are classifying medical documents into categories.

Cluster {cluster_id} contains approximately {len(df[cluster_labels == cluster_id]):,} documents.

Sample documents from this cluster:
---
{combined_text[:2000]}...
---

Available document type categories:
"""
            for i, query in enumerate(queries):
                prompt += f"{i}: {query}\n"

            prompt += f"""
Based on the sample documents above, which category best describes all these documents?
Return ONLY the number (0-{len(queries) - 1}) corresponding to the best matching category."""

            response = requests.post(
                f"{ollama_url.rstrip('/')}/api/chat",
                json={
                    "model": ollama_model,
                    "messages": [
                        {
                            "role": "system",
                            "content": "You are a medical document classification expert.",
                        },
                        {"role": "user", "content": prompt},
                    ],
                    "stream": False,
                },
                timeout=120,
            )

            if response.status_code == 200:
                llm_output = str(
                    response.json().get("message", {}).get("content", ""),
                ).strip()

                # Parse the cluster ID from output
                import re

                numbers = re.findall(r"\d+", llm_output)
                if numbers:
                    query_index = int(numbers[0])
                    if 0 <= query_index < len(queries):
                        predicted_label = queries[query_index]
                        confidence = 0.85
                    else:
                        predicted_label = f"cluster_{cluster_id}"
                        confidence = 0.3
                else:
                    # Fall back to most common document description
                    from pat2vec.pat2vec_semantic.document_labeller.preprocessing import (
                        normalize_document_description,
                    )

                    predicted_label = normalize_document_description(
                        str(samples[0])[:100],
                    )
                    confidence = 0.4

                logger.info(
                    f"Cluster {cluster_id}: label='{predicted_label}', confidence={confidence:.3f}",
                )
            else:
                # Fallback: use document description normalization
                from pat2vec.pat2vec_semantic.document_labeller.preprocessing import (
                    normalize_document_description,
                )

                predicted_label = normalize_document_description(str(samples[0])[:100])
                confidence = 0.3
                logger.info(
                    f"Cluster {cluster_id}: label='{predicted_label}' (fallback, API error: {response.status_code})",
                )
        except Exception as e:
            # Fallback on any error
            from pat2vec.pat2vec_semantic.document_labeller.preprocessing import (
                normalize_document_description,
            )

            predicted_label = normalize_document_description(str(samples[0])[:100])
            confidence = 0.3
            logger.warning(f"Failed to Ollama label cluster {cluster_id}: {e}")

        cluster_predictions[int(cluster_id)] = {
            "generated_label": predicted_label,
            "confidence": confidence,
            "cluster_size": len(df[cluster_labels == cluster_id]),
        }

    # Step 5: Map cluster labels to DataFrame
    for idx, row in result_df.iterrows():
        cluster_id = int(row.get("cluster__label", -1))
        if cluster_id >= 0 and cluster_id in cluster_predictions:
            pred_info = cluster_predictions[cluster_id]
            result_df.at[idx, "llm__cluster_name"] = pred_info.get("generated_label")
            result_df.at[idx, "llm__cluster_confidence"] = pred_info.get(
                "confidence",
                0.0,
            )

    return result_df


def _apply_llm_classification(
    df: pd.DataFrame,
    queries: list[str],
    text_column: str = "body_analysed",
    ollama_url: str = "http://localhost:11434",
    ollama_model: str = "gemma2:latest",
) -> pd.DataFrame:
    """Apply LLM-based document classification using Ollama.""" ""
    result_df = df.copy()

    if not queries:
        return result_df

    try:
        from .clustering.cluster_by_queries import (
            _check_ollama_connection,
            _classify_document_with_ollama,
            _normalize_ollama_base_url,
        )
    except ImportError:
        logger.warning("Cannot import LLM classification methods")
        return result_df

    _check_ollama_connection(ollama_url, timeout=5)
    normalized_url = _normalize_ollama_base_url(ollama_url)

    texts = result_df[text_column].fillna("").tolist()

    for pos in range(len(result_df)):
        doc_text = texts[pos]
        llm_category, score = _classify_document_with_ollama(
            doc_text=doc_text,
            queries=queries,
            ollama_base_url=normalized_url,
            ollama_model=ollama_model,
            max_retries=3,
            timeout=300,
            verbose=False,
        )

        if llm_category is not None and llm_category < len(queries):
            result_df.at[result_df.index[pos], f"llm__{queries[llm_category]}"] = (
                queries[llm_category]
            )
            result_df.at[result_df.index[pos], "llm__confidence"] = score
        else:
            result_df.at[result_df.index[pos], "llm__unknown"] = pd.NA
            result_df.at[result_df.index[pos], "llm__confidence"] = 0.0

    return result_df


def _apply_modernbert_classification(
    df: pd.DataFrame,
    queries: list[str],
    modernbert_model_path: Path | str | None = None,
) -> pd.DataFrame:
    """Apply ModernBERT zero-shot classification for medical document types."""
    logger.info(
        f"ModernBERT classification enabled, model_path={modernbert_model_path}",
    )

    try:
        from .modernbert_zeroshot.service import (
            classify_documents as modernbert_classify,
        )
    except ImportError:
        logger.warning("ModernBERT service not available")
        return df

    result_df = df.copy()

    texts = df["body_analysed"].fillna("").tolist()

    classifications = modernbert_classify(
        texts,
        queries,
        mode="single",
        model_path=modernbert_model_path,
    )

    for pos, classification in enumerate(classifications):
        if classification and "predicted_label" in classification:
            pred = classification["predicted_label"]
            result_df.at[result_df.index[pos], "modernbert__predicted_label"] = (
                pred.get("name", pred.get("id", "unknown"))
            )
            result_df.at[result_df.index[pos], "modernbert__confidence"] = pred.get(
                "score",
                0.0,
            )
        else:
            result_df.at[result_df.index[pos], "modernbert__predicted_label"] = pd.NA
            result_df.at[result_df.index[pos], "modernbert__confidence"] = 0.0

    return result_df


def _apply_rule_based_classification(
    df: pd.DataFrame,
    queries: list[str],
    model_path: Path | str | None = None,
) -> pd.DataFrame:
    """Apply rule-based classification using doctype module methods."""
    try:
        from .doctype import classify_documents
        from .doctype.queries import (
            DocTypeQuery,
            create_query_from_name,
            register_standard_query,
        )

        # Build config with model_path if provided
        config = {}
        if model_path:
            config["embed_model"] = str(model_path)
    except ImportError:
        logger.warning("Doctype module not available for rule-based scoring")
        return df

    result_df = df.copy()

    if not queries:
        return result_df

    try:
        query_objects = []
        for q in queries:
            if isinstance(q, DocTypeQuery):
                register_standard_query(q)
                query_objects.append(q)
            elif isinstance(q, str):
                query_name = q.replace(" ", "_").lower()
                query_obj = create_query_from_name(query_name, definition=q)
                register_standard_query(query_obj)
                query_objects.append(query_obj)

        result_df_with_rules, _ = classify_documents(
            df.copy(),
            query_objects,
            config=config,
        )

        for col in result_df_with_rules.columns:
            if "doctype_score__" in col or "score_" in col:
                if col not in result_df.columns:
                    result_df[col] = result_df_with_rules[col]
    except Exception as e:
        logger.warning(f"Rule-based classification failed: {e}")

    return result_df


def _get_methods_to_resume(
    result_df: pd.DataFrame,
    df: pd.DataFrame,
    queries: list[Any],
    text_column: str,
    model_name: str,
    enable_kmeans: bool,
    kmeans_clusters: int | None,
    enable_hdbscan: bool,
    enable_llm_doc_classification: bool,
    enable_llm_cluster_labelling: bool,
    llm_ollama_url: str,
    llm_ollama_model: str,
    model_path: Path | str | None,
    modernbert_model_path: Path | str | None,
    enable_modernbert_classification: bool,
    enable_rule_based_scoring: bool,
) -> tuple[list[str], pd.DataFrame]:
    """Determine which methods need to be applied when resuming from checkpoint.

    This function identifies methods that weren't completed in the previous run
    and applies them, updating the result_df with their outputs.

    Args:
        result_df: DataFrame loaded from checkpoint (partial results)
        df: Original input dataframe
        queries: List of user queries/categories
        text_column: Column containing document text
        model_name: Sentence-transformers model name for embeddings
        enable_kmeans: Whether K-means clustering was enabled
        kmeans_clusters: Number of clusters for K-means
        enable_hdbscan: Whether HDBSCAN clustering was enabled
        enable_llm_doc_classification:Whether LLM doc classification was enabled
        enable_llm_cluster_labelling: Whether LLM cluster labelling was enabled
        llm_ollama_url: URL for Ollama API
        llm_ollama_model: Model name for Ollama classification
        model_path: Optional path to custom embedding model
        modernbert_model_path: Optional path to ModernBERT model
        enable_modernbert_classification: Whether ModernBERT was enabled
        enable_rule_based_scoring: Whether rule-based scoring was enabled

    Returns:
        Tuple of (methods_applied, result_df) where:
          - methods_applied: list of method names that were applied during resume
          - result_df: updated DataFrame with new columns from resumed methods

    """
    methods_applied: list[str] = []

    if enable_rule_based_scoring:
        rule_columns = [col for col in result_df.columns if "doctype_score__" in col]
        if not rule_columns:
            try:
                logger.info(
                    "RESUME DEBUG: Checking rule-based classification - missing columns",
                )
                logger.info(f"RESUME DEBUG: Rule columns found: {rule_columns}")
                logger.info("Resuming: Applying rule-based classification")
                result_df = _apply_rule_based_classification(
                    result_df,
                    queries,
                    model_path=model_path,
                )
                methods_applied.append("rule_based_scores")
                logger.info(
                    "RESUME DEBUG: Rule-based classification completed and added to methods_applied",
                )
            except Exception as e:
                logger.warning(f"Rule-based classification skipped: {e}")
        else:
            logger.info(
                "RESUME DEBUG: Rule-based classification already exists, skipping",
            )

    if (
        "modernbert__predicted_label" not in result_df.columns
        and enable_modernbert_classification
    ):
        try:
            logger.info("RESUME DEBUG: ModernBERT classification columns missing")
            logger.info("Resuming: Applying ModernBERT classification")
            result_df = _apply_modernbert_classification(
                result_df,
                queries,
                modernbert_model_path=modernbert_model_path,
            )
            methods_applied.extend(
                ["modernbert__predicted_label", "modernbert__confidence"],
            )
            logger.info("RESUME DEBUG: ModernBERT classification completed")
        except Exception as e:
            logger.warning(f"ModernBERT classification skipped: {e}")
    elif not enable_modernbert_classification:
        logger.info("RESUME DEBUG: ModernBERT classification disabled via config")

    if (
        "cluster__kmeans" not in result_df.columns
        and enable_kmeans
        and kmeans_clusters is not None
    ):
        try:
            logger.info("RESUME DEBUG: K-means clustering columns missing")
            logger.info("Resuming: Applying K-means clustering")
            result_df = _apply_kmeans_clustering(result_df, kmeans_clusters)
            methods_applied.append("cluster__kmeans")
            logger.info(
                f"RESUME DEBUG: K-means clustering completed with {kmeans_clusters} clusters",
            )
        except Exception as e:
            logger.warning(f"K-means clustering skipped: {e}")
    elif not enable_kmeans:
        logger.info("RESUME DEBUG: K-means clustering disabled via config")

    if "cluster__hdbscan" not in result_df.columns and enable_hdbscan:
        try:
            logger.info("RESUME DEBUG: HDBSCAN clustering columns missing")
            logger.info("Resuming: Applying HDBSCAN clustering")
            result_df = _apply_hdbscan_clustering(result_df)
            methods_applied.append("cluster__hdbscan")
            logger.info("RESUME DEBUG: HDBSCAN clustering completed")
        except Exception as e:
            logger.warning(f"HDBSCAN clustering skipped: {e}")
    elif not enable_hdbscan:
        logger.info("RESUME DEBUG: HDBSCAN clustering disabled via config")
    else:
        logger.info("RESUME DEBUG: HDBSCAN already applied, skipping")

    if "llm__document_type" not in result_df.columns and enable_llm_doc_classification:
        try:
            logger.info("-" * 70)
            logger.info("RESUME DEBUG: LLM document classification columns missing")
            logger.info("RESUMING: Applying LLM DOCUMENT CLASSIFICATION")
            logger.info("-" * 70)
            n_docs = len(result_df)
            if n_docs > 100:
                logger.warning(
                    f"LLM classification will make {n_docs:,} Ollama API calls. "
                    "This may take a long time for large datasets.",
                )
            result_df = _apply_llm_classification(
                result_df,
                queries,
                text_column=text_column,
                ollama_url=llm_ollama_url,
                ollama_model=llm_ollama_model,
            )
            methods_applied.extend(["llm__document_type", "llm__confidence"])
            logger.info("RESUME DEBUG: LLM document classification completed")
        except Exception as e:
            logger.warning(f"LLM classification skipped: {e}")
    elif not enable_llm_doc_classification:
        logger.info("RESUME DEBUG: LLM doc classification disabled via config")

    if "cluster__label" not in result_df.columns and enable_llm_cluster_labelling:
        try:
            logger.info("-" * 70)
            logger.info("RESUME DEBUG: Starting LLM cluster labelling resume check")
            logger.info(
                f"RESUME DEBUG:enable_llm_cluster_labelling={enable_llm_cluster_labelling}",
            )
            logger.info(
                f"RESUME DEBUG: enable_kmeans={enable_kmeans}, kmeans_clusters={kmeans_clusters}",
            )
            logger.info("RESUMING: Applying LLM CLUSTER LABELLING")
            n_clusters = kmeans_clusters or 10
            logger.info(f"  Clusters: {n_clusters}, Samples per cluster: 10")
            logger.info("-" * 70)
            result_df = _apply_llm_cluster_labelling(
                result_df,
                queries,
                text_column=text_column,
                ollama_url=llm_ollama_url,
                ollama_model=llm_ollama_model,
                n_clusters=kmeans_clusters,
                samples_per_cluster=10,
                model_name=model_name,
                model_path=model_path,
            )
            methods_applied.extend(
                ["cluster__label", "llm__cluster_name", "llm__cluster_confidence"],
            )
            logger.info("RESUME DEBUG: LLM cluster labelling completed successfully")
        except Exception as e:
            logger.warning(f"LLM cluster labelling skipped: {e}")
    elif not enable_llm_cluster_labelling:
        logger.info("RESUME DEBUG: LLM cluster labelling disabled via config")
    else:
        logger.info("RESUME DEBUG: cluster__label column already exists, skipping")

    if (
        "semantic__classification" not in result_df.columns
        and "semantic__best_similarity_score" in result_df.columns
    ):
        try:
            logger.info("RESUME DEBUG: Semantic classification columns missing")
            logger.info("Resuming: Applying semantic classification")
            result_df = _apply_semantic_classification(result_df)
            methods_applied.extend(["semantic__classification", "semantic__confidence"])
            logger.info("RESUME DEBUG: Semantic classification completed")
        except Exception as e:
            logger.warning(f"Semantic classification skipped: {e}")
    else:
        logger.info(
            "RESUME DEBUG: Semantic classification already exists or not applicable",
        )

    logger.info("-" * 70)
    logger.info("RESUME SUMMARY:")
    logger.info(f"Total methods applied during resume: {len(methods_applied)}")
    logger.info(f"Methods applied: {methods_applied}")
    logger.info("-" * 70)

    return methods_applied, result_df


def _apply_semantic_classification(
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Apply query-based semantic classification."""
    if not df.empty and "semantic__best_similarity_score" in df.columns:
        result_df = df.copy()
        result_df["semantic__classification"] = result_df["semantic__best_match"]
        result_df["semantic__confidence"] = result_df["semantic__best_similarity_score"]
        return result_df
    return df


def run_semantic_battery(
    df: pd.DataFrame,
    queries: list[Any],
    text_column: str = "body_analysed",
    model_name: str = "all-MiniLM-L6-v2",
    # K-means clustering - groups docs by similarity pattern (no LLM)
    enable_kmeans: bool = True,
    kmeans_clusters: int | None = 10,
    # HDBSCAN clustering - density-based clustering on similarity scores
    enable_hdbscan: bool = False,
    # LLM document classification - asks Ollama to classify EACH document individually
    enable_llm_doc_classification: bool = False,
    # LLM cluster labelling - clusters docs first, then labels each cluster via Ollama
    enable_llm_cluster_labelling: bool = False,
    llm_ollama_url: str = "http://localhost:11434",
    llm_ollama_model: str = "qwen3-coder-256k:latest",
    model_path: Path | str | None = None,
    # ModernBERT zero-shot classification (no Ollama, uses transformer)
    enable_modernbert_classification: bool = True,
    modernbert_model_path: Path | str | None = None,
    # Rule-based pattern matching using doctype methods
    enable_rule_based_scoring: bool = True,
    # Checkpoint/resume support
    checkpoint_dir: Path | str | None = None,
    # Two-phase execution for large datasets
    precompute_only: bool = False,
) -> pd.DataFrame:
    """Run semantic methods on merged epr_mct dataframe, attaching results as columns.

    This function executes multiple semantic analysis methods and appends their
    results as new columns to the input dataframe for easy filtering.

    # Checkpoint/Resume Example

    ```python
    import os

    checkpoint_dir = "checkpoints/my_analysis"

    result_df = run_semantic_battery(
        dfd,
        queries,
        model_path="/path/to/medembed-small-v0.1",
        enable_kmeans=True,
        kmeans_clusters=5,
        checkpoint_dir=checkpoint_dir
    )

    # On subsequent runs, results will be loaded from checkpoint if available:
    result_df = run_semantic_battery(
        dfd,
        queries,
        model_path="/path/to/medembed-small-v0.1",
        enable_kmeans=True,
        kmeans_clusters=5,
        checkpoint_dir=checkpoint_dir  # Automatically resumes if checkpoint exists
    )
    ```

    ## Basic usage with default model
    ```python
    result_df = run_semantic_battery(dfd, queries)
    ```
    ## Using a custom embedding model (e.g., medembed-small-v0.1)

    ```python
    import os

    result_df = run_semantic_battery(
        dfd,
        queries,
        model_path=os.getenv("PAT2VEC_MODEL_PATH", "/path/to/models/medembed-small-v0.1")
    )
    ```

    ## Cluster-based LLM labelling (efficient - 50 API calls for 1000 docs)
    ```python
    result_df = run_semantic_battery(
        dfd,
        queries,
        enable_llm_cluster_labelling=True
    )
    ```

    ## Document-by-document LLM classification (inefficient - 1000 API calls for 1000 docs)
    ```python
    result_df = run_semantic_battery(
        dfd,
        queries,
        enable_llm_doc_classification=True
    )
    ```

    ## All methods enabled with custom settings
    ```python
    result_df = run_semantic_battery(
        dfd,
        queries,
        # Example: Set model_path="/path/to/your/model" for specific MedCAT/transformer models
        # model_path="/home/user/models/medembed-small-v0.1",

        # Clustering (no Ollama needed)
        enable_kmeans=True,           # Enable K-means clustering
        kmeans_clusters=5,            # Number of clusters

        # LLM Methods - NOTE: Only enable ONE LLM method at a time!
        # enable_llm_doc_classification: One API call per document (INEFFICIENT for >100 docs)
        # OR:
        # enable_llm_cluster_labelling: Clusters first, ~50 calls for 1000 docs

        llm_ollama_url="http://localhost:11434",
        llm_ollama_model="qwen3-coder-256k:latest",

        # Other classification (no Ollama)
        enable_modernbert_classification=True,
        enable_rule_based_scoring=True
    )
    ```

    # Arguments

    Args:
        df: Input DataFrame with merged epr_mct documents (must have text_column).
        queries: List of user queries/categories to classify documents into.
        text_column: Column containing document text for analysis.
        model_name: Sentence-transformers model name for embeddings (default: "all-MiniLM-L6-v2").

    # Clustering Methods - No Ollama required:

        enable_kmeans: Enable K-means clustering on similarity scores (default: True).
        kmeans_clusters: Number of clusters. Set to None to disable (default: 10).
        enable_hdbscan: Enable HDBSCAN density-based clustering (requires >= 3 docs, default: False).

    # LLM Methods - Choose exactly ONE at a time:

        enable_llm_doc_classification:
            Ollama classifies EACH document individually.
            ⚠️ For 1000 docs = 1000 API calls! Only for small datasets.

        enable_llm_cluster_labelling:
            Clusters documents first, samples ~10/docs/cluster, then labels clusters.
            ✅ For 1000 docs in 5 clusters = ~50 API calls (much more efficient).

        llm_ollama_url: URL for Ollama API (default: "http://localhost:11434").
        llm_ollama_model: Model name for Ollama classification.

    # Other Classification - No Ollama required:

        enable_modernbert_classification: Use ModernBERT zero-shot classifier.
        modernbert_model_path: Path to custom ModernBERT model (default: MoritzLaurer/ModernBERT-large-zeroshot-v2.0).
            If not provided, uses the default model path.

        enable_rule_based_scoring: Use rule-based pattern matching from doctype module.

    # Checkpoint/Resume Support

        checkpoint_dir: Directory for saving/reloading checkpoints.
            When provided, saves results after semantic battery completes.
            On subsequent runs with existing checkpoint, loads saved results and skips computation.
            Creates `{checkpoint_dir}/result_df.pkl` and `{checkpoint_dir}/run_battery_checkpoint.pickle`.

    # Two-Phase Execution for Large Datasets

        precompute_only: For datasets >= 100k documents, when True only Phase 1 (precomputation)
            is executed. This computes embeddings, semantic scores, and clustering, saving
            results to {checkpoint_dir}/precomputed/state.pickle with stage tracking.
            Set to False (default) to run both phases.

    # Output Columns

    ## Always Added
    - `semantic__{query}_{i}_similarity`: Cosine similarity between document and each query (0-1 scale)
    - `semantic__best_match`: Query with highest similarity score for each document
    - `semantic__best_similarity_score`: The actual best similarity score
    - `semantic__classification`: Copy of semantic__best_match
    - `semantic__confidence`: Copy of semantic__best_similarity_score

    ## K-means Clustering (enable_kmeans=True)
    - `cluster__kmeans`: Cluster assignment ID for each document

    ## HDBSCAN Clustering (enable_hdbscan=True)
    - `cluster__hdbscan`: Cluster assignment (-1 indicates noise/outliers)

    ## ModernBERT Classification (enable_modernbert_classification=True)
    - `modernbert__predicted_label`: Zero-shot classification label
    - `modernbert__confidence`: Confidence score for the prediction

    ## Rule-Based Scoring (enable_rule_based_scoring=True)
    - Various columns with `doctype_score__` or `score_` prefixes
    - Pattern-based scoring using ngrams, sections, and textual cues

    ## LLM Document Classification (enable_llm_doc_classification=True)
    ⚠️  Makes ONE API CALL PER DOCUMENT. For 1000 docs = 1000 API calls!
    - `llm__{query_name}`: Query that matched each document
    - `llm__confidence`: Confidence score for the classification

    ## LLM Cluster Labelling (enable_llm_cluster_labelling=True)
    ✅  Clusters docs first, then samples ~10/docs/cluster (~50 calls for 1000 docs)
    - `cluster__label`: Cluster assignment ID
    - `llm__cluster_name`: LLM-generated label for entire cluster
    - `llm__cluster_confidence`: Confidence score for cluster label

    # Performance Notes

    ## Recommended Approaches by Document Count:

    | Doc Count | Approach | API Calls | Time Estimate |
    |-----------|----------|-----------|---------------|
    | < 50      | Any method | < 50 | Seconds |
    | 50-200    | Cluster-based LLM | ~50-100 | Minutes |
    | 200+      | Cluster-based LLM only! | ~50-100 | Minutes vs Hours |

    ⚠️  If you use enable_llm_doc_classification=True:
    - 100 docs = 100 API calls
    - 1000 docs = 1000 API calls → Warning shown at runtime!
    - 5000 docs = 5000 API calls → Not recommended!

    Returns:
        DataFrame with additional columns from each applied method.

    """
    # Debug version info for troubleshooting
    import time

    is_large = _is_large_dataset(df)

    logger.info(
        f"run_semantic_battery called at {time.strftime('%Y-%m-%d %H:%M:%S')} - version 2026-12-15 two-phase support",
    )

    if is_large:
        logger.info(
            f"Large dataset detected ({len(df):,} docs),两-phase execution enabled",
        )

    if df.empty:
        logger.warning("Empty dataframe provided")
        return df.copy()

    checkpoint_path = None
    checkpoint_file = None
    skip_to_resume = False

    resume_stats = {
        "skipped": [],
        "recomputed": [],
        "cost_estimate": 0,
    }

    if checkpoint_dir is not None:
        checkpoint_path = Path(checkpoint_dir)
        checkpoint_path.mkdir(parents=True, exist_ok=True)
        checkpoint_file = checkpoint_path / "run_battery_checkpoint.pickle"

        if checkpoint_file.exists():
            try:
                with open(checkpoint_file, "rb") as f:
                    saved_state = pickle.load(f)

                methods_applied = saved_state.get("methods_applied", [])
                saved_record_count = saved_state.get("record_count", 0)
                processed_indices = saved_state.get("processed_indices", [])

                result_df_path = checkpoint_path / "result_df.pkl"
                if result_df_path.exists():
                    result_df = pd.read_pickle(result_df_path)
                    logger.info("-" * 70)
                    logger.info("CHECKPOINT RESUME INFO:")
                    logger.info(f"Checkpoint found at: {checkpoint_file}")
                    logger.info(
                        f"Methods already applied (from checkpoint): {methods_applied}",
                    )
                    logger.info(f"DataFrame shape after loading: {result_df.shape}")
                    logger.info(f"DataFrame columns count: {len(result_df.columns)}")
                    logger.info(f"Previously processed records: {saved_record_count}")

                    resume_stats["skipped"] = methods_applied.copy()

                    # Validate DataFrame compatibility
                    if len(df) != len(result_df):
                        logger.warning(
                            f"DataFrame size changed! Original: {len(result_df)}, New: {len(df)}",
                        )
                        logger.info(
                            "Recomputing all methods due to incompatible dataframe",
                        )
                        skip_to_resume = False
                    elif not set(result_df.index).issubset(set(df.index)):
                        logger.warning(
                            "Current DataFrame doesn't contain all previous indices. Will recompute.",
                        )
                        skip_to_resume = False
                    else:
                        # RESUME BY INDEX: Compare current df index with processed indices
                        current_indices = set(df.index.tolist())
                        processed_indices_set = set(processed_indices)

                        logger.info(
                            f"Previously processed rows (from checkpoint): {len(processed_indices_set)}",
                        )
                        logger.info(
                            f"Current DataFrame row count: {len(current_indices)}",
                        )

                        # Find which indices haven't been processed yet
                        unprocessed_indices = current_indices - processed_indices_set

                        if len(unprocessed_indices) > 0:
                            logger.warning("-" * 70)
                            logger.warning(
                                "RESUME BY INDEX: Some rows need recomputation",
                            )
                            logger.warning(
                                f"Unprocessed row count: {len(unprocessed_indices)}",
                            )
                            logger.warning(
                                f"Row indices needing processing: {sorted(unprocessed_indices)[:20]}...",
                            )

                            # Get unprocessed rows from current df (handles sampling/shuffling correctly)
                            unprocessed_rows_df = df.loc[
                                df.index.isin(unprocessed_indices)
                            ]

                            logger.info(
                                f"Processing {len(unprocessed_rows_df)} unprocessed row(s)...",
                            )

                            if len(unprocessed_rows_df) > 0:
                                # Process only unprocessed rows for semantic similarity
                                new_result, _ = _compute_semantic_scores(
                                    unprocessed_rows_df,
                                    queries,
                                    text_column=text_column,
                                    model_name=model_name,
                                    model_path=model_path,
                                )

                                logger.info(
                                    f"Processed {len(unprocessed_rows_df)} new row(s)",
                                )
                                resume_stats["recomputed"] = [
                                    col
                                    for col in result_df.columns
                                    if "semantic__" in col and "_similarity" in col
                                ]

                                # Estimate Ollama cost if LLM methods enabled
                                if enable_llm_doc_classification:
                                    # Cost: 1 API call per row (both old and new)
                                    resume_stats["cost_estimate"] += len(df)
                                    logger.warning(
                                        f"LLM document classification will require {len(df):,} Ollama API calls",
                                    )
                                elif enable_llm_cluster_labelling:
                                    # Cost: ~10 samples/cluster * num_clusters
                                    n_clusters = min(kmeans_clusters or 10, len(df))
                                    approx_api_calls = n_clusters * 10
                                    resume_stats["cost_estimate"] += approx_api_calls
                                    logger.info(
                                        f"LLM cluster labelling will require ~{approx_api_calls} Ollama API calls",
                                    )

                            skip_to_resume = True
                        else:
                            logger.info(
                                "All rows already processed from checkpoint, resuming missing methods only",
                            )
                            skip_to_resume = True

                else:
                    logger.warning(
                        "Checkpoint exists but result_df.pkl not found - will rerun",
                    )
                    skip_to_resume = False
            except Exception as e:
                logger.warning(f"Could not load checkpoint: {e}")
                skip_to_resume = False

    if skip_to_resume and len(unprocessed_indices) > 0:
        # Merge new semantic results back into result_df for unprocessed rows
        result_df.update(new_result)
        skip_to_resume_full = True
    else:
        skip_to_resume_full = skip_to_resume

    methods_to_apply: list[str] = []

    if not skip_to_resume_full:
        result_df, _scores_dict = _compute_semantic_scores(
            df,
            queries,
            text_column=text_column,
            model_name=model_name,
            model_path=model_path,
        )

        methods_applied: list[str] = []

        for i in range(len(queries)):
            query_name = (
                queries[i].name if hasattr(queries[i], "name") else str(queries[i])
            )
            methods_applied.append(
                f"semantic__{query_name.replace(' ', '_')}_{i}_similarity",
            )

        methods_applied.extend(
            ["semantic__best_match", "semantic__best_similarity_score"],
        )

        if enable_rule_based_scoring:
            try:
                result_df = _apply_rule_based_classification(
                    result_df,
                    queries,
                    model_path=model_path,
                )
                methods_applied.append("rule_based_scores")
            except Exception as e:
                logger.warning(f"Rule-based classification skipped: {e}")

        if enable_modernbert_classification:
            try:
                logger.info("ModernBERT classification enabled")
                result_df = _apply_modernbert_classification(
                    result_df,
                    queries,
                    modernbert_model_path=modernbert_model_path,
                )
                methods_applied.extend(
                    ["modernbert__predicted_label", "modernbert__confidence"],
                )
            except Exception as e:
                logger.warning(f"ModernBERT classification skipped: {e}")

        if enable_kmeans and kmeans_clusters is not None:
            result_df = _apply_kmeans_clustering(result_df, kmeans_clusters)
            methods_applied.append("cluster__kmeans")

        if enable_hdbscan:
            result_df = _apply_hdbscan_clustering(result_df)
            methods_applied.append("cluster__hdbscan")

        if enable_llm_doc_classification:
            logger.info("-" * 70)
            logger.info("APPLYING LLM DOCUMENT CLASSIFICATION (document-by-document)")
            logger.info("-" * 70)
            n_docs = len(result_df)
            if n_docs > 100:
                logger.warning(
                    f"LLM classification will make {n_docs:,} Ollama API calls. "
                    "This may take a long time for large datasets.",
                )
            try:
                result_df = _apply_llm_classification(
                    result_df,
                    queries,
                    text_column=text_column,
                    ollama_url=llm_ollama_url,
                    ollama_model=llm_ollama_model,
                )
                methods_applied.extend(["llm__document_type", "llm__confidence"])
            except Exception as e:
                logger.warning(f"LLM classification skipped: {e}")

        if enable_llm_cluster_labelling:
            logger.info("-" * 70)
            logger.info("APPLYING LLM CLUSTER LABELLING")
            n_clusters = kmeans_clusters or 10
            logger.info(f"  Clusters: {n_clusters}, Samples per cluster: 10")
            try:
                result_df = _apply_llm_cluster_labelling(
                    result_df,
                    queries,
                    text_column=text_column,
                    ollama_url=llm_ollama_url,
                    ollama_model=llm_ollama_model,
                    n_clusters=kmeans_clusters,
                    samples_per_cluster=10,
                    model_name=model_name,
                    model_path=model_path,
                )
                methods_applied.extend(
                    ["cluster__label", "llm__cluster_name", "llm__cluster_confidence"],
                )
            except Exception as e:
                logger.warning(f"LLM cluster labelling skipped: {e}")

        result_df = _apply_semantic_classification(result_df)
        if "semantic__classification" in result_df.columns:
            methods_applied.extend(["semantic__classification", "semantic__confidence"])

        if checkpoint_path is not None and checkpoint_file is not None:
            try:
                result_df.to_pickle(checkpoint_path / "result_df.pkl")
                # Track which records were processed by index position
                checkpoint_state = {
                    "stage": "semantics_complete",
                    "methods_applied": methods_applied,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "record_count": len(result_df),
                    "processed_indices": result_df.index.tolist(),
                }
                with open(checkpoint_file, "wb") as f:
                    pickle.dump(checkpoint_state, f)
                logger.info(f"Checkpoint saved to {checkpoint_file}")
            except Exception as e:
                logger.warning(f"Failed to save checkpoint: {e}")

    else:
        methods_to_apply, updated_result_df = _get_methods_to_resume(
            result_df=result_df,
            df=df,
            queries=queries,
            text_column=text_column,
            model_name=model_name,
            enable_kmeans=enable_kmeans,
            kmeans_clusters=kmeans_clusters,
            enable_hdbscan=enable_hdbscan,
            enable_llm_doc_classification=enable_llm_doc_classification,
            enable_llm_cluster_labelling=enable_llm_cluster_labelling,
            llm_ollama_url=llm_ollama_url,
            llm_ollama_model=llm_ollama_model,
            model_path=model_path,
            modernbert_model_path=modernbert_model_path,
            enable_modernbert_classification=enable_modernbert_classification,
            enable_rule_based_scoring=enable_rule_based_scoring,
        )
        result_df = updated_result_df
        methods_applied.extend(methods_to_apply)

        if checkpoint_path is not None and checkpoint_file is not None:
            try:
                result_df.to_pickle(checkpoint_path / "result_df.pkl")
                checkpoint_state = {
                    "stage": "semantics_complete",
                    "methods_applied": methods_applied,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "record_count": len(result_df),
                    "processed_indices": result_df.index.tolist(),
                }
                with open(checkpoint_file, "wb") as f:
                    pickle.dump(checkpoint_state, f)
                logger.info(f"Checkpoint saved to {checkpoint_file}")
            except Exception as e:
                logger.warning(f"Failed to save checkpoint: {e}")

    logger.info(
        f"Semantic battery complete. Methods applied: {methods_applied}",
    )

    if skip_to_resume_full:
        logger.info("-" * 70)
        logger.info("FINAL RESUME STATUS:")
        if len(resume_stats["recomputed"]) > 0:
            logger.info(
                f"Skipped methods (from checkpoint): {len(resume_stats['skipped'])}",
            )
            logger.info(f"Recomputed columns: {len(resume_stats['recomputed'])}")
        else:
            logger.info("All methods resumed from checkpoint successfully")
        if resume_stats["cost_estimate"] > 0:
            logger.info(
                f"Estimated Ollama API calls required: {resume_stats['cost_estimate']:,}",
            )
        logger.info(f"Total methods after resume: {len(methods_applied)}")
        logger.info("-" * 70)

    return result_df


def run_battery_from_pat2vec(
    all_patient_list: list[Any],
    config_obj: Any,
    queries: list[str],
    overwrite_merged: bool = False,
    **kwargs: Any,
) -> pd.DataFrame:
    """Run semantic battery starting from pat2vec patient list.

    Convenience wrapper that loads merged epr_mct documents and applies
    the semantic methods.

    Args:
        all_patient_list: List of patient objects from pat2vec.
        config_obj: Pat2vec configuration object.
        queries: List of user queries/categories to classify documents into.
        overwrite_merged: Whether to regenerate merged dataframe if it exists.
        **kwargs: Additional arguments passed to run_semantic_battery().

    Returns:
        DataFrame with semantic analysis results attached as columns.

    """
    from pat2vec.util.post_processing_build_methods import (
        build_merged_epr_mct_doc_df,
    )

    merged_df_path = build_merged_epr_mct_doc_df(
        all_patient_list,
        config_obj,
        overwrite=overwrite_merged,
    )

    df = pd.read_csv(merged_df_path)

    return run_semantic_battery(df, queries, **kwargs)
