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
        )
        results_df = score_df
        report["queries_processed"].append(query.name)
        report["stage_counts"][query.name] = stage_info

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

    stage_counts = {"rules": 0, "embeddings": 0, "llm_judge": 0}

    # Stage A: Rule-based scoring (all documents)
    if verbosity >= 2:
        logger.debug(f"Stage 1: Scoring rules for {query.name}")

    rule_scores = compute_rule_scores(
        df,
        query.name,
        text_col=text_col,
        desc_col=desc_col,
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

    # Fuse scores using documented default weights with rule bias for keyword-rich queries
    fused_scores = fuse_rule_scores(rule_scores, weights=None)
    embed_scores = embed_scores_result["embed_score"]

    # Balanced fusion: 50% rule + 50% embedding (better separation for keyword-heavy queries)
    final_scores = 0.5 * fused_scores + 0.5 * embed_scores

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

        iterator = uncertain_indices
        if verbosity >= 2 and len(uncertain_indices) > 10:
            from tqdm import tqdm

            iterator = tqdm(
                uncertain_indices,
                desc=f"LLM judge ({query.name})",
                leave=False,
            )

        for idx in iterator:
            text = str(df.loc[idx, text_col])
            score, _evidence = llm_judge.score_document(
                text=text,
                query_name=query.name,
                query_definition=(
                    query.definition if hasattr(query, "definition") else ""
                ),
            )
            final_scores[idx] = score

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


def create_fusion_model() -> Any:
    """Create a default fusion model that combines scored stages.

    Uses documented weighted averages until calibrated models are trained.
    The weights are: rule_score=0.5, embed_score=0.5 (balanced for keyword-rich queries)
    """
    # Default weights (documented in fused_scores calculation)
    return None  # Will use hard-coded weights for now
