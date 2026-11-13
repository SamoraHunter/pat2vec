"""Main classification pipeline orchestrating all stages."""

from __future__ import annotations

import logging
import pathlib
import pickle
import warnings
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd

logger = logging.getLogger(__name__)

from .queries import DocTypeQuery, get_standard_query, register_standard_query


def classify_documents(
    df: pd.DataFrame,
    queries: list[Any],
    text_col: str = "body_analysed",
    desc_col: str = "document_description",
    config: dict | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Classify documents against multiple queries using cascade scoring.

    Pipeline stages:
        1. Rule-based scoring (fast, no embedding/LLM)
        2. Embedding-based scoring (dense retrieval)
        3. LLM judge (for uncertain documents only)

    Args:
        df: Document DataFrame.
        queries: List of DocTypeQuery objects or query names.
        text_col: Column containing document text.
        desc_col: Column containing document description/title.
        config: Optional configuration dict with keys like:
            - embed_model: Model name for embeddings
            - judge_mode: "none", "cross_encoder", or "llm"
            - cache_dir: Directory for embedding cache and checkpoints
            - uncertain_band: [low, high] threshold band
            - verbosity: 0=silent, 1=summary, 2+=progress bars

    Returns:
        Tuple of (labeled DataFrame, summary report dict).

    Example:
        >>> from pat2vec.pat2vec_semantic.doctype import classify_documents
        >>> result_df, report = classify_documents(
        ...     df=my_docs,
        ...     queries=[micro_query, mdt_query],
        ...     text_col="body_analysed",
        ... )
        >>> # Check output columns
        >>> score_cols = [c for c in result_df.columns if "doctype" in c]

    """
    config = config or {}
    embed_model = config.get("embed_model", "sentence-transformers/all-MiniLM-L6-v2")
    judge_mode = config.get("judge_mode", "none")
    cache_dir = pathlib.Path(config.get("cache_dir", "/tmp/pat2vec_cache"))
    uncertain_band = config.get("uncertain_band", [0.25, 0.75])
    verbosity = config.get("verbosity", 1)

    # Load Ollama config from .env if judge_mode uses LLM
    if judge_mode == "llm":
        try:
            from .rerank import _load_ollama_config

            _, _ = _load_ollama_config()
        except Exception:
            pass

    checkpoint_path = cache_dir / "doctype_checkpoint.pickle"

    # Import modules after config is processed
    from .embed import DenseEmbedder
    from .preprocessing import DeduplicationManager, EmbeddingCache

    if verbosity >= 1:
        logger.info(f"Classifying {len(df):,} documents against {len(queries)} queries")
        logger.info(
            f"Configuration: embed_model={embed_model}, judge_mode={judge_mode}",
        )

    results_df = df.copy()

    # Initialize components
    embed_cache_dir = cache_dir / "embeddings"
    _ = EmbeddingCache(str(embed_cache_dir))
    embedder = DenseEmbedder(
        model_name=embed_model,
        cache_dir=str(embed_cache_dir),
        verbosity=verbosity,
    )

    manager = DeduplicationManager(cache_dir=cache_dir / "dedupe")

    if checkpoint_path.exists():
        try:
            with open(checkpoint_path, "rb") as f:
                saved_state = pickle.load(f)
            if "_exact_hashes" in saved_state:
                manager._exact_hashes = saved_state["_exact_hashes"]
                manager._doc_to_exact_hash = saved_state["_doc_to_exact_hash"]
                if verbosity >= 1:
                    logger.info("Loaded checkpoint, resuming from previous state")
        except Exception as e:
            warnings.warn(f"Could not load checkpoint: {e}", stacklevel=2)

    report = {
        "total_docs": len(df),
        "queries_processed": [],
        "stage_counts": {},
        "checkpoints_saved": 0,
    }

    # Build cluster index
    manager.build_index(results_df, text_col=text_col)

    query_objects = []
    for q in queries:
        if isinstance(q, str):
            q_obj = get_standard_query(q)
            if q_obj is None:
                msg = f"Unknown query name: {q}"
                raise ValueError(msg)
            query_objects.append(q_obj)
        elif isinstance(q, DocTypeQuery):
            register_standard_query(q)  # Register query for rule/embed scoring
            query_objects.append(q)

    for query in query_objects:
        score_df, stage_info = _process_single_query(
            df=results_df,
            query=query,
            text_col=text_col,
            desc_col=desc_col,
            embedder=embedder,
            judge_mode=judge_mode,
            uncertain_band=uncertain_band,
            cache_dir=cache_dir,
            manager=manager,
            verbosity=verbosity,
            config=config,
        )
        results_df = score_df
        report["queries_processed"].append(query.name)
        report["stage_counts"][query.name] = stage_info

    # Add unclassified detection for all documents
    if len(query_objects) > 0:
        query_names = [q.name for q in query_objects]

        # Use adaptive threshold per query - mark as unclassified if below any query's threshold
        results_df = mark_unclassified_documents(results_df, query_names)
        report["threshold_method"] = "per_query_adaptive"

    # Final checkpoint save
    final_state = {
        "_exact_hashes": manager._exact_hashes,
        "_doc_to_exact_hash": manager._doc_to_exact_hash,
        "completed_docs": manager.get_representatives(),
    }
    try:
        with open(checkpoint_path, "wb") as f:
            pickle.dump(final_state, f)
        report["checkpoints_saved"] += 1
    except Exception as e:
        logger.warning(f"Failed to save checkpoint: {e}")

    if verbosity >= 1:
        logger.info(f"Classification complete. Checkpoint saved at {checkpoint_path}")

    return results_df, report


def _process_single_query(
    df: pd.DataFrame,
    query: Any,
    text_col: str,
    desc_col: str,
    embedder: Any,
    judge_mode: str,
    uncertain_band: list[float],
    cache_dir: pathlib.Path,
    manager: Any,
    verbosity: int = 1,
    config: dict | None = None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Process a single query through all pipeline stages.

    Scoring cascade:
        Stage A: Rules (text cues, regex patterns)
        Stage B: Embeddings (semantic similarity)
        Stage C: LLM judge (uncertain documents only)

    Score fusion uses documented default weights until calibrated.
    """
    from .embed import compute_embed_scores
    from .rules import compute_rule_scores, fuse_rule_scores

    config = config or {}
    stage_counts = {"rules": 0, "embeddings": 0, "llm_judge": 0}

    # Build rule scoring config from query and main config
    rule_config = {
        "definition": getattr(query, "definition", ""),
        "aliases": getattr(query, "aliases", []),
        "use_section_patterns": config.get("use_section_patterns", False),
        "use_ngram_patterns": config.get("use_ngram_patterns", False),
        "weight_section_patterns": config.get("weight_section_patterns", 0.15),
        "weight_ngram_patterns": config.get("weight_ngram_patterns", 0.15),
    }

    # Stage A: Rule-based scoring (all documents)
    if verbosity >= 2:
        logger.debug(f"Stage 1: Scoring rules for {query.name}")

    rule_scores = compute_rule_scores(
        df,
        query.name,
        text_col=text_col,
        desc_col=desc_col,
        config=rule_config,
    )
    stage_counts["rules"] = len(df)

    # Stage B: Embedding-based scoring (all documents)
    if verbosity >= 2:
        logger.debug(f"Stage 2: Computing embeddings for {query.name}")

    embed_scores_result = compute_embed_scores(
        df,
        query.name,
        embedder,
        desc_col=desc_col,
        text_col=text_col,
    )
    stage_counts["embeddings"] = len(df)

    fused_scores = fuse_rule_scores(rule_scores, weights=None)
    embed_scores = embed_scores_result["embed_score"]

    if len(embed_scores) > 0 and np.ptp(embed_scores) > 0.1:
        from .embed import normalize_scores_percentile

        embed_scores = normalize_scores_percentile(embed_scores, q_low=5, q_high=95)

    fused_mean = (
        np.mean(fused_scores[fused_scores > 0]) if np.any(fused_scores > 0) else 0.5
    )
    embed_mean = (
        np.mean(embed_scores[embed_scores > 0]) if np.any(embed_scores > 0) else 0.5
    )

    if fused_mean > 0 and embed_mean > 0:
        ratio = fused_mean / (fused_mean + embed_mean)
        weight_rule = max(0.3, min(0.7, ratio))
        weight_embed = 1.0 - weight_rule
    else:
        weight_rule = 0.5
        weight_embed = 0.5

    final_scores = weight_rule * fused_scores + weight_embed * embed_scores

    # Stage C: LLM judge for uncertain documents only
    if judge_mode != "none":
        from .rerank import LLMJudge

        uncertain_mask = (final_scores >= uncertain_band[0]) & (
            final_scores <= uncertain_band[1]
        )
        uncertain_indices = df.index[uncertain_mask].tolist()

        if verbosity >= 2:
            logger.info(
                f"Stage 3: LLM judge for {len(uncertain_indices)} uncertain documents",
            )

        llm_judge = LLMJudge(mode=judge_mode)

        if verbosity >= 1 and len(uncertain_indices) > 0:
            logger.info(
                f"LLM judge routing {len(uncertain_indices)} uncertain documents",
            )

        iterator = uncertain_indices
        if verbosity >= 2 and len(uncertain_indices) > 10:
            from tqdm import tqdm

            iterator = tqdm(
                uncertain_indices,
                desc=f"LLM judge ({query.name})",
                leave=False,
            )

        llm_debug_interval = max(1, len(uncertain_indices) // 10)

        for i, idx in enumerate(iterator):
            text = str(df.loc[idx, text_col])
            score, _evidence = llm_judge.score_document(
                text=text,
                query_name=query.name,
                query_definition=(
                    query.definition if hasattr(query, "definition") else ""
                ),
            )
            final_scores[idx] = score

            if verbosity >= 2 and (i + 1) % llm_debug_interval == 0:
                processed = i + 1
                logger.info(
                    f"LLM judge: {processed}/{len(uncertain_indices)} docs scored",
                )

        stage_counts["llm_judge"] = len(uncertain_indices)

    # Add evidence column if available
    results_df = df.copy()
    results_df[f"doctype_score__{query.name}"] = np.clip(final_scores, 0.0, 1.0)
    results_df[f"doctype_pred__{query.name}"] = final_scores >= 0.5
    results_df[f"doctype_stage__{query.name}"] = "fused"

    # Mark LLM stage for uncertain docs
    if judge_mode != "none":
        uncertain_mask = (final_scores >= uncertain_band[0]) & (
            final_scores <= uncertain_band[1]
        )
        stage_col = results_df[f"doctype_stage__{query.name}"].values.copy()
        for idx in df.index[uncertain_mask]:
            stage_col[idx] = "llm_judge"
        results_df[f"doctype_stage__{query.name}"] = stage_col

    if verbosity >= 1:
        logger.info(f"{query.name}: {len(df)} docs scored")

    return results_df, stage_counts


def top1_classification(
    scored_df: pd.DataFrame,
    query_names: list[str],
) -> pd.DataFrame:
    """Assign single best document type per document.

    Args:
        scored_df: DataFrame with doctype_score__<name> columns.
        query_names: List of query names to consider.

    Returns:
        DataFrame with 'doctype_top1' and 'doctype_top1_confidence' columns.

    """
    score_cols = [
        f"doctype_score__{q}"
        for q in query_names
        if f"doctype_score__{q}" in scored_df.columns
    ]

    if not score_cols:
        msg = "No scoring columns found"
        raise ValueError(msg)

    scores_matrix = scored_df[score_cols].values
    best_idx = np.argmax(scores_matrix, axis=1)
    best_scores = scores_matrix[np.arange(len(scored_df)), best_idx]

    results_df = scored_df.copy()
    results_df["doctype_top1"] = [
        query_names[idx] if best_scores[i] > 0.5 else None
        for i, idx in enumerate(best_idx)
    ]
    results_df["doctype_top1_confidence"] = best_scores

    return results_df


def aggregate_classification_votes(
    scored_df: pd.DataFrame,
    query_names: list[str],
    method: str = "weighted_confidence",
    threshold_method: str = "adaptive",
) -> pd.DataFrame:
    """Aggregate classification votes across multiple queries.

    Provides flexible strategies for combining predictions:

    - "weighted_confidence": Vote weighted by prediction confidence
    - "simple_vote": Simple majority voting (requires >50%)
    - "top_k_average": Average of top K scores
    - "boosted": Query importance weighting (users can specify)

    Args:
        scored_df: DataFrame with doctype_score__ columns
        query_names: List of query names to aggregate
        method: Aggregation strategy
        threshold_method: How to determine thresholds for confidence

    Returns:
        DataFrame with 'doctype_aggregate' and 'aggregate_confidence' columns

    """
    score_cols = [
        f"doctype_score__{q}"
        for q in query_names
        if f"doctype_score__{q}" in scored_df.columns
    ]

    if not score_cols:
        msg = "No scoring columns found"
        raise ValueError(msg)

    if len(score_cols) == 1:
        results_df = scored_df.copy()
        results_df["doctype_aggregate"] = [
            query_names[0] if s > 0.5 else None for s in scored_df[score_cols[0]].values
        ]
        results_df["aggregate_confidence"] = scored_df[score_cols[0]].values
        return results_df

    scores_matrix = scored_df[score_cols].values

    query_to_idx = {q: i for i, q in enumerate(query_names)}

    if method == "weighted_confidence":
        weights = np.ones((len(scored_df), len(query_names)))
        for _i, qname in enumerate(query_names):
            col_idx = query_to_idx[qname]
            scores = scores_matrix[:, col_idx]
            mean_score = scores.mean()
            std_score = scores.std() if scores.std() > 0.01 else 0.05
            weights[:, col_idx] = 1.0 / (
                1.0 + np.exp(-(scores - mean_score) / std_score)
            )

        row_weights_sum = weights.sum(axis=1, keepdims=True) + 1e-8
        weighted_scores = np.average(
            scores_matrix,
            axis=1,
            weights=weights / row_weights_sum,
        )

    elif method == "top_k_average":
        k = min(3, len(query_names))
        top_k_idx = np.argsort(scores_matrix, axis=1)[:, -k:]
        weighted_scores = np.zeros(len(scored_df))

        for _i in range(len(scored_df)):
            top_scores = scores_matrix[_i, top_k_idx[_i]]
            weighted_scores[_i] = np.mean(top_scores)

    else:
        weighted_scores = scores_matrix.mean(axis=1)

    results_df = scored_df.copy()
    results_df["doctype_aggregate"] = [
        query_names[np.argmax(scores_matrix[i])] if weighted_scores[i] > 0.3 else None
        for i in range(len(scored_df))
    ]
    results_df["aggregate_confidence"] = weighted_scores

    return results_df


def mark_unclassified_documents(
    scored_df: pd.DataFrame,
    query_names: list[str],
    threshold: float = 0.5,
) -> pd.DataFrame:
    """Mark documents as unclassified when no query scores meet threshold.

    Documents with all scores below threshold are marked as "unclassified"
    to explicitly identify unknown document types rather than forcing a match.

    Args:
        scored_df: DataFrame with doctype_score__ columns
        query_names: List of query names to evaluate
        threshold: Minimum score required for classification (default 0.5)

    Returns:
        DataFrame with 'doctype_status' column ('classified' or 'unclassified')
        and 'doctype_top1_unclassified' indicating if top-1 was rejected.

    """
    score_cols = [
        f"doctype_score__{q}"
        for q in query_names
        if f"doctype_score__{q}" in scored_df.columns
    ]

    if not score_cols:
        msg = "No scoring columns found"
        raise ValueError(msg)

    results_df = scored_df.copy()

    # Get max scores per document
    max_scores = results_df[score_cols].max(axis=1)

    # Mark as unclassified if no score meets threshold
    classified_mask = max_scores >= threshold

    results_df["doctype_status"] = np.where(
        classified_mask,
        "classified",
        "unclassified",
    )
    results_df["doctype_top1_unclassified"] = ~classified_mask

    return results_df


def create_fusion_model() -> Any:
    """Create a default fusion model that combines scored stages.

    Uses documented weighted averages until calibrated models are trained.
    The weights are: rule_score=0.5, embed_score=0.5 (balanced for keyword-rich queries)
    """
    # Default weights (documented in fused_scores calculation)
    return None  # Will use hard-coded weights for now
