"""Clustering methods for document queries and classification."""

import json
import logging
import os
import re

try:
    from tqdm import tqdm
except ImportError:
    tqdm = None  # type: ignore
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests

logger = logging.getLogger(__name__)


def _normalize_ollama_base_url(base_url: str) -> str:
    """Normalize Ollama base URL by removing trailing slashes and /v1 suffix.

    Args:
        base_url: Base URL for Ollama API

    Returns:
        Normalized base URL without trailing slash or /v1 suffix

    """
    normalized = base_url.rstrip("/")
    return normalized.removesuffix("/v1")


def _check_ollama_connection(ollama_base_url: str, timeout: int = 5) -> bool:
    """Check if Ollama server is accessible before making classification requests.

    This also triggers Ollama to load the model into memory (warm-up).

    Args:
        ollama_base_url: Base URL for Ollama API
        timeout: Connection timeout in seconds

    Returns:
        True if connection successful, False otherwise

    """
    import requests

    try:
        logger.info(f"WARM-UP: Checking Ollama availability at {ollama_base_url}")
        response = requests.get(
            f"{ollama_base_url}/api/tags",
            timeout=timeout,
            headers={"Content-Type": "application/json"},
        )
        if response.status_code == 200:
            tags_response = response.json()
            # /api/tags returns {"models": [{"model": "name"}, ...]}
            available_models = [
                m.get("model", "") for m in tags_response.get("models", [])
            ]
            logger.info(
                f"WARM-UP: Ollama server accessible, available models: {available_models}",
            )
            return True
        msg = f"Ollama server returned HTTP {response.status_code}"
        logger.error(f"WARM-UP: {msg}")
        raise RuntimeError(msg)
    except requests.exceptions.ConnectionError as e:
        msg = f"Ollama connection failed at {ollama_base_url}: {e}"
        logger.error(f"WARM-UP: {msg}")
        return False
    except requests.exceptions.Timeout:
        msg = f"Ollama connection timeout after {timeout}s at {ollama_base_url}"
        logger.error(f"WARM-UP: {msg}")
        return False
    except Exception as e:
        msg = f"Unexpected error connecting to Ollama at {ollama_base_url}: {e}"
        logger.error(f"WARM-UP: {msg}")
        return False


def cluster_docs_with_llm_classification(
    df: pd.DataFrame,
    queries: list[str],
    model_name: str | None = None,
    model_path: str | None = None,
    ollama_base_url: str = "http://localhost:11434",
    ollama_model: str = "gemma2:latest",
    max_retries: int = 3,
    timeout: int = 300,
    show_progress: bool = False,
    verbose: bool = False,
) -> pd.DataFrame:
    """Classify documents into query categories using LLM or semantic similarity.

    Args:
        df: Document DataFrame with 'body_analysed' column
        queries: List of query/category descriptions to classify documents into
        model_name: Sentence-transformers model name for embeddings (fallback)
        model_path: Path to local embedding model (fallback)
        ollama_base_url: Base URL for Ollama API
        ollama_model: Model name for Ollama classification
        max_retries: Maximum retry attempts for LLM calls
        timeout: Request timeout in seconds
        show_progress: Show progress bar
        verbose: Enable detailed logging (default=False)

    Returns:
        DataFrame with 'llm_document_type' and 'llm_score' columns added

    """
    # Warm-up check for Ollama - but don't fail since other methods still work
    _check_ollama_connection(ollama_base_url, timeout=5)

    if df.empty:
        return df.copy()

    if model_name is None and model_path is None:
        msg = "Must provide either model_name or model_path for embeddings"
        raise ValueError(msg)

    result_df = df.copy()
    result_df["llm_document_type"] = pd.NA
    result_df["llm_score"] = pd.NA

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for semantic fallback"
        raise ImportError(msg) from e

    from pathlib import Path

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        # Check for local model first, then fall back to HuggingFace
        # Use REPO_ROOT from nb_temp_setup if available (set as PAT2VEC_REPO_ROOT), otherwise use working directory
        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(
                    f"local_files_only failed ({e}), attempting without restriction",
                )
                # Use local_files_only first to prevent network access
                try:
                    embedding_model = SentenceTransformer(
                        model_name,
                        local_files_only=True,
                    )
                except Exception as e:
                    logger.warning(f"local_files_only failed ({e}), falling back")
                    embedding_model = SentenceTransformer(model_name)

    query_embeddings = embedding_model.encode(
        queries,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    if show_progress and tqdm is not None:
        doc_iterator = tqdm(
            enumerate(result_df["body_analysed"].fillna("")),
            total=len(result_df),
            desc="Classifying documents",
            unit="doc",
            dynamic_ncols=True,
        )
    else:
        doc_iterator = enumerate(result_df["body_analysed"].fillna(""))

    for pos, doc_text in doc_iterator:
        normalized_url = _normalize_ollama_base_url(ollama_base_url)
        llm_category, score = _classify_document_with_ollama(
            doc_text=doc_text,
            queries=queries,
            ollama_base_url=normalized_url,
            ollama_model=ollama_model,
            max_retries=max_retries,
            timeout=timeout,
            verbose=verbose,
        )

        # Validate LLM category index against query list size
        if llm_category is not None and llm_category >= len(queries):
            logger.warning(
                f"LLM returned out-of-range index {llm_category} (max={len(queries)-1})",
            )
            llm_category, score = None, 0.0

        if llm_category is not None:
            result_df.at[result_df.index[pos], "llm_document_type"] = queries[
                llm_category
            ]
            result_df.at[result_df.index[pos], "llm_score"] = score
        else:
            semantic_category, semantic_score = _semantic_classification(
                doc_text=doc_text,
                query_embeddings=query_embeddings,
                queries=queries,
                embedding_model=embedding_model,
            )
            if semantic_category is not None:
                result_df.at[result_df.index[pos], "llm_document_type"] = queries[
                    semantic_category
                ]
            else:
                result_df.at[result_df.index[pos], "llm_document_type"] = pd.NA
            result_df.at[result_df.index[pos], "llm_score"] = semantic_score

    return result_df


def _classify_document_with_ollama(
    doc_text: str,
    queries: list[str],
    ollama_base_url: str,
    ollama_model: str,
    max_retries: int,
    timeout: int,
    verbose: bool = False,
) -> tuple[int | None, float | None]:
    """Classify document using Ollama LLM API.

    Args:
        doc_text: Document text to classify
        queries: List of query descriptions for classification options
        ollama_base_url: Base URL for Ollama API (e.g., http://localhost:11434)
        ollama_model: Model name for Ollama classification
        max_retries: Maximum retry attempts for LLM calls
        timeout: Request timeout in seconds

    Returns:
        Tuple of (query_index, score) or (None, None) if fallback needed

    """
    prompt = _build_classification_prompt(doc_text=doc_text, queries=queries)

    logger.info(f"OLLAMA API CALL to {ollama_base_url}")
    if verbose:
        logger.info(f"OLLAMA MODEL: {ollama_model}")
        prompt_preview = prompt[:300] + ("..." if len(prompt) > 300 else "")
        logger.info(f"OLLAMA PROMPT: {prompt_preview}")

    for attempt in range(max_retries):
        try:
            # Use Ollama chat API with messages array
            messages = [
                {"role": "system", "content": _build_chat_system_prompt()},
                {"role": "user", "content": prompt},
            ]

            response = requests.post(
                f"{ollama_base_url}/api/chat",
                json={
                    "model": ollama_model,
                    "messages": messages,
                    "stream": False,
                },
                timeout=timeout,
            )
            if verbose:
                logger.info(f"OLLAMA RESPONSE status: {response.status_code}")

            if response.status_code != 200:
                logger.error(
                    f"Ollama API returned status {response.status_code}: {response.text[:500]}",
                )

            response.raise_for_status()

            response_json = response.json()
            llm_output = str(response_json.get("message", {}).get("content", ""))

            if verbose:
                output_preview = (
                    f"{llm_output[:200]}..." if len(llm_output) > 200 else llm_output
                )
                logger.info(f"OLLAMA OUTPUT: {output_preview}")

            query_index, score = _parse_llm_response(
                llm_output=llm_output,
                n_queries=len(queries),
            )

            if query_index is not None:
                logger.info(
                    f"Successfully classified document into index {query_index} (score: {score})",
                )
                return query_index, score

        except requests.exceptions.Timeout as e:
            logger.error(
                f"Ollama API request timed out after {timeout}s "
                f"(attempt {attempt + 1}/{max_retries}): {e}",
            )
        except requests.exceptions.ConnectionError as e:
            logger.error(
                f"Ollama API connection error (attempt {attempt + 1}/{max_retries}): {e}",
            )
        except (requests.exceptions.RequestException, json.JSONDecodeError) as e:
            logger.warning(
                f"Ollama API attempt {attempt + 1}/{max_retries} failed: {e}",
            )

    return None, None


def _build_chat_system_prompt() -> str:
    """Build system prompt for Ollama chat API."""
    return "You are a document classifier. Classify documents into provided categories."


def _build_classification_prompt(doc_text: str, queries: list[str]) -> str:
    """Build user prompt for LLM document classification."""
    queries_str = "\n".join(f"{i}: {query}" for i, query in enumerate(queries))

    return (
        "You are a medical document classifier. Given a document and a list of "
        "document types, classify the document into one of the categories.\n\n"
        "- Document:\n"
        f"{doc_text[:2000]}...\n\n"
        "- Available categories (index: description):\n"
        f"{queries_str}\n"
        f"- {len(queries)}: Unknown/None - for documents that do not match any of the above categories\n\n"
        'Return a JSON object with format: {"category_index": N, "confidence": X.XX}\n'
        "- category_index: The index number of the most appropriate category (0-based), "
        f"or {len(queries)} if none match.\n"
        "- confidence: A float between 0.0 and 1.0 representing your confidence.\n\n"
        "IMPORTANT: Return ONLY valid JSON. Do not include any other text, "
        "explanations, or formatting."
    )


def _parse_llm_response(llm_output: str, n_queries: int) -> tuple[int | None, float]:
    """Parse LLM response to extract query index and confidence score.

    Args:
        llm_output: Raw string output from LLM (may be JSON or plain text)
        n_queries: Number of queries for validation

    Returns:
        Tuple of (query_index or None if invalid/out-of-range, confidence_score)

    """
    llm_output = llm_output.strip()

    # Try to parse as JSON first
    try:
        response_data = json.loads(llm_output)

        if isinstance(response_data, dict):
            query_index = response_data.get("category_index")
            score = response_data.get("confidence", 0.7)

            if query_index is not None:
                try:
                    query_index = int(query_index)
                except (ValueError, TypeError):
                    logger.warning(
                        f"Could not parse category_index '{query_index}' as integer",
                    )
                else:
                    # -1 or n_queries means no match found (valid in this context)
                    if query_index in (-1, n_queries):
                        return None, 0.0

                    if 0 <= query_index < n_queries:
                        try:
                            score = float(score)
                            if 0.0 <= score <= 1.0:
                                logger.info(
                                    f"Parsed JSON response: index={query_index}, score={score}",
                                )
                                return query_index, score
                            logger.warning(f"Score {score} out of range [0, 1]")
                        except (ValueError, TypeError):
                            logger.warning(
                                f"Could not parse confidence as float: {score}",
                            )
                    else:
                        logger.warning(
                            f"category_index {query_index} out of range (n_queries={n_queries})",
                        )
    except json.JSONDecodeError:
        pass

    # Fallback: try to extract numbers from text
    numbers = re.findall(r"-?\d+(?:\.\d+)?", llm_output)

    if not numbers:
        logger.warning(f"No numbers found in LLM response: {llm_output[:100]}")
        return None, 0.0

    try:
        query_index = int(numbers[0])
    except ValueError:
        logger.warning(f"Could not parse '{numbers[0]}' as integer")
        return None, 0.0

    # -1 or n_queries means no match found (valid in this context)
    if query_index in (-1, n_queries):
        return None, 0.0

    # Validate index is within bounds
    if query_index >= n_queries:
        logger.warning(
            f"LLM response index {query_index} out of range (n_queries={n_queries})",
        )
        return None, 0.0

    score = float(numbers[1]) if len(numbers) > 1 else 0.7
    try:
        if 0.0 <= score <= 1.0:
            logger.info(f"Parsed text response: index={query_index}, score={score}")
            return query_index, score
    except (ValueError, TypeError):
        pass

    logger.warning(f"Score {score} not in valid range [0, 1], using default")
    score = 0.7

    return query_index, score


def _semantic_classification(
    doc_text: str,
    query_embeddings: np.ndarray,
    queries: list[str],
    embedding_model: Any,
) -> tuple[int | None, float]:
    """Classify document using semantic similarity to queries.

    Args:
        doc_text: Document text to classify
        query_embeddings: Pre-computed embeddings for queries
        queries: List of query descriptions
        embedding_model: Sentence-transformers model

    Returns:
        Tuple of (query_index or None if no matching, confidence_score)

    """
    doc_embedding = embedding_model.encode(
        [doc_text],
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)[0]

    from sklearn.metrics.pairwise import cosine_similarity

    similarities = cosine_similarity(
        doc_embedding.reshape(1, -1),
        query_embeddings,
    )[0]

    max_idx = int(np.argmax(similarities))
    max_score = float(similarities[max_idx])

    if max_score < 0.3:
        return None, max_score

    return max_idx, max_score


def _encode_documents(embedding_model: Any, texts: list[str]) -> np.ndarray:
    """Encode multiple documents to embeddings.

    Args:
        embedding_model: Sentence-transformers model instance
        texts: List of text strings to encode

    Returns:
        Array of encoded document embeddings

    """
    return embedding_model.encode(
        texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)


def _encode_queries(embedding_model: Any, queries: list[str]) -> np.ndarray:
    """Encode query strings to embeddings.

    Args:
        embedding_model: Sentence-transformers model instance
        queries: List of query strings to encode

    Returns:
        Array of encoded query embeddings

    """
    return embedding_model.encode(
        queries,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)


def get_llm_classification_summary(
    df: pd.DataFrame,
    type_column: str = "llm_document_type",
) -> dict[str, Any]:
    """Generate summary statistics from LLM classification results.

    Args:
        df: DataFrame with classification results
        type_column: Column containing document types

    Returns:
        Dictionary mapping each document type to count, examples, and scores

    Raises:
        ValueError: If classification column is missing

    """
    if type_column not in df.columns:
        msg = f"Classification column '{type_column}' not found in DataFrame"
        raise ValueError(msg)

    if df.empty:
        return {}

    summary = {}
    valid_types = df[type_column].dropna().unique()

    for doc_type in valid_types:
        mask = df[type_column] == doc_type
        type_df = df[mask]

        summary[str(doc_type)] = {
            "count": len(type_df),
            "percentage": (
                round(len(type_df) / len(df) * 100, 2) if len(df) > 0 else 0.0
            ),
            "example_texts": type_df.get("body_analysed", "").dropna().head(3).tolist(),
        }

        if "llm_score" in df.columns:
            summary[str(doc_type)]["avg_score"] = round(
                type_df["llm_score"].dropna().mean(),
                3 if len(type_df) > 0 else 0.0,
            )

    return summary


def cluster_docs_batched(
    df: pd.DataFrame,
    queries: list[str],
    batch_size: int = 32,
    method: str = "kmeans",
    model_name: str | None = None,
    model_path: str | None = None,
) -> pd.DataFrame:
    """Cluster documents in batches for memory efficiency.

    Args:
        df: Document DataFrame
        queries: List of query descriptions for classification
        batch_size: Number of documents to process per batch
        method: Clustering method ("kmeans", "hierarchical")
        model_name: Sentence-transformers model name
        model_path: Path to local embedding model

    Returns:
        Clustered DataFrame with appropriate cluster columns

    Raises:
        ValueError: If invalid method is specified

    """
    valid_methods = ["kmeans", "hierarchical"]
    if method not in valid_methods:
        msg = f"Batched mode only supports {valid_methods}, got '{method}'"
        raise ValueError(msg)

    if df.empty:
        return df.copy()

    result_df = df.copy()

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for clustering"
        raise ImportError(msg) from e

    from pathlib import Path

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        # Check for local model first, then fall back to HuggingFace
        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only first to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(f"local_files_only failed ({e}), falling back")
                embedding_model = SentenceTransformer(model_name)

    embeddings = embedding_model.encode(
        result_df["body_analysed"].fillna("").tolist(),
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    if method == "kmeans":
        from sklearn.cluster import KMeans

        n_clusters = min(10, len(df))
        clusterer = KMeans(n_clusters=n_clusters, random_state=42)
        labels = clusterer.fit_predict(embeddings)
        result_df["kmeans_cluster"] = labels

    elif method == "hierarchical":
        from sklearn.cluster import AgglomerativeClustering

        n_clusters = min(10, len(df))
        clusterer = AgglomerativeClustering(n_clusters=n_clusters)
        labels = clusterer.fit_predict(embeddings)
        result_df["hierarchical_cluster"] = labels

    if queries:
        query_embeddings = embedding_model.encode(
            queries,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        from sklearn.metrics.pairwise import cosine_similarity

        for pos in range(len(result_df)):
            doc_emb = embeddings[pos].reshape(1, -1)
            similarities = cosine_similarity(doc_emb, query_embeddings)[0]
            best_idx = int(np.argmax(similarities))
            result_df.at[result_df.index[pos], "query_match"] = queries[best_idx]
            result_df.at[result_df.index[pos], "query_score"] = float(
                similarities[best_idx],
            )

    return result_df


def cluster_docs_approximate(
    df: pd.DataFrame,
    queries: list[str],
    method: str = "hnsw",
    model_name: str | None = None,
    model_path: str | None = None,
) -> pd.DataFrame:
    """Cluster documents using approximate nearest neighbor search.

    Args:
        df: Document DataFrame
        queries: List of query descriptions
        method: Clustering method (currently only "hnsw")
        model_name: Sentence-transformers model name
        model_path: Path to local embedding model

    Returns:
        Clustered DataFrame with approximate cluster assignments

    """
    if method != "hnsw":
        msg = f"Approximate mode only supports 'hnsw', got '{method}'"
        raise ValueError(msg)

    try:
        import hnswlib
    except ImportError as e:
        msg = "hnswlib not installed. Install with: pip install hnswlib"
        raise ImportError(msg) from e

    if df.empty:
        return df.copy()

    result_df = df.copy()

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for clustering"
        raise ImportError(msg) from e

    from pathlib import Path

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        # Check for local model first, then fall back to HuggingFace
        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only first to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(f"local_files_only failed ({e}), falling back")
                embedding_model = SentenceTransformer(model_name)

    documents = result_df["body_analysed"].fillna("").tolist()
    doc_embeddings = embedding_model.encode(
        documents,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    query_embeddings = embedding_model.encode(
        queries,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    all_embeddings = np.vstack([doc_embeddings, query_embeddings])
    dim = all_embeddings.shape[1]

    index = hnswlib.Index(space="cosine", dim=dim)
    index.init_map(max_elements=len(all_embeddings), ef_construction=200)
    index.add_items(all_embeddings)

    doc_labels = []
    for i in range(len(doc_embeddings)):
        labels, _distances = index.knn_query(
            doc_embeddings[i].reshape(1, -1),
            k=min(len(queries), 5),
        )
        best_idx = int(labels[0][0])
        if best_idx < len(queries):
            doc_labels.append(queries[best_idx])
        else:
            doc_labels.append("other")

    result_df["hnsw_cluster"] = doc_labels

    return result_df


def cluster_docs_streaming(
    df: pd.DataFrame,
    queries: list[str],
    model_name: str | None = None,
    model_path: str | None = None,
    batch_size: int = 1000,
) -> pd.DataFrame:
    """Cluster documents using streaming approach for very large datasets.

    Args:
        df: Document DataFrame
        queries: List of query descriptions
        model_name: Sentence-transformers model name
        model_path: Path to local embedding model
        batch_size: Number of documents to process per batch

    Returns:
        Clustered DataFrame with streaming cluster assignments

    """
    if df.empty:
        return df.copy()

    result_df = df.copy()

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for clustering"
        raise ImportError(msg) from e

    from pathlib import Path

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        # Check for local model first, then fall back to HuggingFace
        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only first to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(f"local_files_only failed ({e}), falling back")
                embedding_model = SentenceTransformer(model_name)

    texts = result_df["body_analysed"].fillna("").tolist()
    embeddings = []

    for i in range(0, len(texts), batch_size):
        batch_texts = texts[i : i + batch_size]
        batch_embeddings = _encode_documents(embedding_model, batch_texts)
        embeddings.append(batch_embeddings)

    all_embeddings = np.vstack(embeddings) if embeddings else np.array([])

    if len(all_embeddings) == 0:
        return df.copy()

    from sklearn.cluster import MiniBatchKMeans

    n_clusters = min(10, len(result_df))
    clusterer = MiniBatchKMeans(
        n_clusters=n_clusters,
        random_state=42,
        batch_size=batch_size,
    )
    labels = clusterer.fit_predict(all_embeddings)
    result_df["streaming_kmeans"] = labels

    if queries:
        query_embeddings = embedding_model.encode(
            queries,
            show_progress_bar=False,
            convert_to_numpy=True,
        ).astype(np.float32)

        from sklearn.metrics.pairwise import cosine_similarity

        for pos in range(len(result_df)):
            doc_emb = all_embeddings[pos].reshape(1, -1)
            similarities = cosine_similarity(doc_emb, query_embeddings)[0]
            best_idx = int(np.argmax(similarities))
            result_df.at[result_df.index[pos], "streaming_query_match"] = queries[
                best_idx
            ]
            result_df.at[result_df.index[pos], "streaming_query_score"] = float(
                similarities[best_idx],
            )

    return result_df


def cluster_docs_all(
    df: pd.DataFrame,
    queries: list[str],
    text_column: str = "body_analysed",
    method: str = "all",
    model_name: str | None = None,
    model_path: str | None = None,
    ollama_base_url: str = "http://localhost:11434",
    ollama_model: str = "gemma2:latest",
    max_retries: int = 3,
    timeout: int = 300,
    enable_kmeans: bool = True,
    enable_hdbscan: bool = True,
    enable_hierarchical: bool = True,
    enable_semantic_clustering: bool = True,
    enable_llm_classification: bool = True,
    use_approximate: bool = False,
    batch_size: int = 1000,
    show_progress: bool = False,
    verbose: bool = False,
) -> pd.DataFrame:
    """Run all clustering and classification methods on documents.

    Args:
        df: Document DataFrame
        queries: List of query descriptions for clustering/classification
        text_column: Column containing document text
        method: Clustering method ("kmeans", "hdbscan", "hierarchical", or "all")
            Note: Use "batched_kmeans" only with cluster_docs_batched(), not this function.
        model_name: Sentence-transformers model name
        model_path: Path to local embedding model
        ollama_base_url: Base URL for Ollama API
        ollama_model: Model name for Ollama classification
        max_retries: Maximum retry attempts for LLM calls
        timeout: Request timeout in seconds
        enable_kmeans: Enable k-means clustering
        enable_hdbscan: Enable HDBSCAN clustering
        enable_hierarchical: Enable hierarchical clustering
        enable_semantic_clustering: Enable semantic similarity based clustering (adds semantic columns)
        enable_llm_classification: Enable LLM-based document classification
        use_approximate: Use approximate nearest neighbor search for large datasets
        batch_size: Batch size for batched processing (not used by this function)
        show_progress: Show progress bar
        verbose: Enable detailed logging (default=False)

    Returns:
        DataFrame with all cluster columns and LLM classification results

    Raises:
        ValueError: If invalid method is specified

    """
    valid_methods = ("kmeans", "hdbscan", "hierarchical", "all")
    if method not in valid_methods:
        msg = f"Invalid method '{method}' for cluster_docs_all(). Valid methods: {valid_methods}"
        raise ValueError(msg)

    # Warm-up check for Ollama - but don't fail since other methods still work
    _check_ollama_connection(ollama_base_url, timeout=5)

    if df.empty:
        return df.copy()

    result_df = df.copy()

    texts = result_df[text_column].fillna("").tolist()

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for clustering"
        raise ImportError(msg) from e

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        if model_name is None:
            model_name = "all-MiniLM-L6-v2"

        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only first to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(f"local_files_only failed ({e}), falling back")
                embedding_model = SentenceTransformer(model_name)

    embeddings = embedding_model.encode(
        texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    query_embeddings = embedding_model.encode(
        queries,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    from sklearn.cluster import AgglomerativeClustering, KMeans

    valid_methods = ("kmeans", "hdbscan", "hierarchical", "all")
    run_kmeans = (
        method in valid_methods and enable_kmeans and (method in {"kmeans", "all"})
    )
    run_hdbscan = (
        method in valid_methods and enable_hdbscan and (method in {"hdbscan", "all"})
    )
    run_hierarchical = (
        method in valid_methods
        and enable_hierarchical
        and (method in {"hierarchical", "all"})
    )

    if run_kmeans:
        n_clusters = min(10, len(df))
        clusterer = KMeans(n_clusters=n_clusters, random_state=42)
        labels = clusterer.fit_predict(embeddings)
        result_df["kmeans_cluster"] = labels

    if run_hdbscan:
        try:
            import hdbscan
        except ImportError as e:
            msg = "hdbscan not installed. Install with: pip install hdbscan"
            raise ImportError(msg) from e

        clusterer = hdbscan.HDBSCAN(min_cluster_size=2)
        labels = clusterer.fit_predict(embeddings)
        result_df["hdbscan_cluster"] = labels

    if run_hierarchical:
        n_clusters = min(10, len(df))
        clusterer = AgglomerativeClustering(n_clusters=n_clusters)
        labels = clusterer.fit_predict(embeddings)
        result_df["hierarchical_cluster"] = labels

    # Add query-based semantic similarity columns for interpretability
    if queries and enable_semantic_clustering:
        from sklearn.metrics.pairwise import cosine_similarity

        query_similarities = cosine_similarity(embeddings, query_embeddings)

        for pos in range(len(result_df)):
            best_query_idx = int(np.argmax(query_similarities[pos]))
            max_similarity = float(query_similarities[pos][best_query_idx])

            result_df.at[result_df.index[pos], "semantic_best_match"] = queries[
                best_query_idx
            ]
            result_df.at[result_df.index[pos], "semantic_similarity_score"] = (
                max_similarity
            )

    if enable_llm_classification:
        result_df["llm_document_type"] = pd.NA
        result_df["llm_score"] = pd.NA
        normalized_url = _normalize_ollama_base_url(ollama_base_url)
        doc_iterator = (
            tqdm(
                enumerate(result_df[text_column].fillna("")),
                total=len(result_df),
                desc="LLM classifying",
                unit="doc",
                dynamic_ncols=True,
            )
            if show_progress and tqdm is not None
            else enumerate(result_df[text_column].fillna(""))
        )

        for pos, doc_text in doc_iterator:
            llm_category, score = _classify_document_with_ollama(
                doc_text=doc_text,
                queries=queries,
                ollama_base_url=normalized_url,
                ollama_model=ollama_model,
                max_retries=max_retries,
                timeout=timeout,
                verbose=verbose,
            )

            unknown_index = len(queries)
            if llm_category is not None and llm_category > unknown_index:
                logger.warning(
                    f"LLM returned out-of-range index {llm_category} (max={unknown_index})",
                )
                llm_category = None

            if llm_category is not None:
                if llm_category == unknown_index:
                    result_df.at[result_df.index[pos], "llm_document_type"] = "Unknown"
                else:
                    result_df.at[result_df.index[pos], "llm_document_type"] = queries[
                        llm_category
                    ]
                result_df.at[result_df.index[pos], "llm_score"] = score
            else:
                semantic_category, semantic_score = _semantic_classification(
                    doc_text=doc_text,
                    query_embeddings=query_embeddings,
                    queries=queries,
                    embedding_model=embedding_model,
                )
                if semantic_category is not None:
                    result_df.iloc[
                        pos,
                        result_df.columns.get_loc("llm_document_type"),
                    ] = queries[semantic_category]
                else:
                    result_df.iloc[
                        pos,
                        result_df.columns.get_loc("llm_document_type"),
                    ] = pd.NA
                result_df.at[result_df.index[pos], "llm_score"] = semantic_score

    return result_df


def cluster_docs_by_queries(
    df: pd.DataFrame,
    queries: list[str],
    text_column: str = "body_analysed",
    method: str = "all",
    model_name: str | None = None,
    model_path: str | None = None,
) -> pd.DataFrame:
    """Cluster documents using query-based semantic similarity.

    Args:
        df: Document DataFrame
        queries: List of query descriptions for clustering
        text_column: Column containing document text
        method: Clustering method ("kmeans", "hdbscan", "hierarchical", or "all")
        model_name: Sentence-transformers model name
        model_path: Path to local embedding model

    Returns:
        Clustered DataFrame with appropriate cluster columns

    """
    # Note: cluster_docs_by_queries does not use Ollama, so no warm-up check needed

    if df.empty:
        return df.copy()

    result_df = df.copy()
    texts = result_df[text_column].fillna("").tolist()

    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        msg = "sentence-transformers required for clustering"
        raise ImportError(msg) from e

    if model_path is not None:
        embedding_model = SentenceTransformer(model_path)
    else:
        if model_name is None:
            model_name = "all-MiniLM-L6-v2"
        # Check for local model first, then fall back to HuggingFace
        project_root_str = os.environ.get("PAT2VEC_REPO_ROOT", "")
        project_root = Path(project_root_str) if project_root_str else Path.cwd()
        local_model_path = project_root / "models" / model_name

        if local_model_path.exists() and local_model_path.is_dir():
            logger.info(f"Loading model from local path: {local_model_path}")
            embedding_model = SentenceTransformer(str(local_model_path))
        else:
            logger.info(
                f"Model not found locally, loading from HuggingFace: {model_name}",
            )
            # Use local_files_only first to prevent network access
            try:
                embedding_model = SentenceTransformer(model_name, local_files_only=True)
            except Exception as e:
                logger.warning(f"local_files_only failed ({e}), falling back")
                embedding_model = SentenceTransformer(model_name)

    embeddings = embedding_model.encode(
        texts,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    query_embeddings = embedding_model.encode(
        queries,
        show_progress_bar=False,
        convert_to_numpy=True,
    ).astype(np.float32)

    from sklearn.cluster import AgglomerativeClustering, KMeans
    from sklearn.metrics.pairwise import cosine_similarity

    if method in ("kmeans", "all"):
        n_clusters = min(10, len(df))
        clusterer = KMeans(n_clusters=n_clusters, random_state=42)
        labels = clusterer.fit_predict(embeddings)
        result_df["kmeans_cluster"] = labels
        query_matches = cosine_similarity(embeddings, query_embeddings)
        for pos in range(len(query_matches)):
            best_query_idx = int(np.argmax(query_matches[pos]))
            result_df.at[result_df.index[pos], f"query_{pos}_similarity"] = float(
                query_matches[pos][best_query_idx],
            )
            result_df.at[result_df.index[pos], "best_query"] = queries[best_query_idx]

    if method in ("hdbscan", "all"):
        try:
            import hdbscan
        except ImportError as e:
            msg = "hdbscan not installed. Install with: pip install hdbscan"
            raise ImportError(msg) from e

        clusterer = hdbscan.HDBSCAN(min_cluster_size=2)
        labels = clusterer.fit_predict(embeddings)
        result_df["hdbscan_cluster"] = labels
        if method != "all":
            query_matches = cosine_similarity(embeddings, query_embeddings)
            for pos in range(len(query_matches)):
                best_query_idx = int(np.argmax(query_matches[pos]))
                result_df.at[result_df.index[pos], "best_query"] = queries[
                    best_query_idx
                ]

    if method in ("hierarchical", "all"):
        n_clusters = min(10, len(df))
        clusterer = AgglomerativeClustering(n_clusters=n_clusters)
        labels = clusterer.fit_predict(embeddings)
        result_df["hierarchical_cluster"] = labels

    return result_df


def get_cluster_breakdown(
    df: pd.DataFrame,
    method: str = "kmeans",
    text_column: str = "body_analysed",
) -> dict[str, dict[str, Any]]:
    """Get detailed breakdown for a clustering method.

    Args:
        df: Clustered DataFrame
        method: Clustering method used ("kmeans", "hierarchical")
        text_column: Column containing document text

    Returns:
        Dict mapping cluster_id to stats (count, percentage, top_terms)

    """
    cluster_col = f"{method}_cluster"
    if cluster_col not in df.columns:
        msg = f"Cluster column '{cluster_col}' not found in DataFrame"
        raise ValueError(msg)

    breakdown = {}
    cluster_sizes = df[cluster_col].value_counts()

    for cluster_id, count in cluster_sizes.items():
        mask = df[cluster_col] == cluster_id
        cluster_df = df[mask]

        all_text = " ".join(
            cluster_df.get(text_column, "").fillna("").tolist(),
        )

        from collections import Counter

        words = all_text.lower().split()
        common_words = [w for w, _ in Counter(words).most_common(10) if len(w) > 3]

        breakdown[str(cluster_id)] = {
            "count": int(count),
            "percentage": round(count / len(df) * 100, 2) if len(df) > 0 else 0.0,
            "top_terms": common_words[:5],
        }

    return breakdown


def plot_cluster_distribution(
    df: pd.DataFrame,
    method: str = "kmeans",
    title: str | None = None,
) -> Any:
    """Plot distribution of documents across clusters.

    Args:
        df: Clustered DataFrame
        method: Clustering method to visualize
        title: Plot title

    Returns:
        Matplotlib figure object

    """
    import matplotlib.pyplot as plt

    cluster_col = f"{method}_cluster"
    if cluster_col not in df.columns:
        msg = f"Cluster column '{cluster_col}' not found"
        raise ValueError(msg)

    cluster_sizes = df[cluster_col].value_counts().sort_index()

    fig, ax = plt.subplots(figsize=(10, 6))
    cluster_ids = [str(c) for c in cluster_sizes.index]
    bars = ax.bar(cluster_ids, cluster_sizes.values)

    ax.set_xlabel("Cluster")
    ax.set_ylabel("Number of Documents")
    ax.set_title(title or f"Document Distribution by {method.upper()} Clustering")

    for bar, count in zip(bars, cluster_sizes.values, strict=False):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + 0.1,
            str(count),
            ha="center",
            va="bottom",
        )

    plt.tight_layout()
    return fig


def plot_query_similarity_distribution(
    df: pd.DataFrame,
    n_queries: int = 3,
    title: str | None = None,
) -> Any:
    """Plot query similarity distribution as heatmap.

    Args:
        df: Clustered DataFrame with query similarity columns
        n_queries: Number of queries to visualize
        title: Plot title

    Returns:
        Matplotlib figure object

    """
    import matplotlib.pyplot as plt

    similarity_cols = [
        col for col in df.columns if "query_" in col and "_similarity" in col
    ][:n_queries]

    if len(similarity_cols) == 0:
        msg = "No query similarity columns found in DataFrame"
        raise ValueError(msg)

    similarity_matrix = df[similarity_cols].values

    fig, ax = plt.subplots(figsize=(12, max(6, len(df) * 0.3)))
    im = ax.imshow(similarity_matrix.T, aspect="auto", cmap="viridis")

    ax.set_yticks(range(len(similarity_cols)))
    ax.set_yticklabels([col.replace("_similarity", "") for col in similarity_cols])
    ax.set_xlabel("Document Index")
    ax.set_title(title or "Document Similarity to Queries")

    plt.colorbar(im, ax=ax, label="Similarity Score")
    plt.tight_layout()
    return fig


def get_cluster_descriptions(
    df: pd.DataFrame,
    queries: list[str],
    text_column: str = "body_analysed",
) -> dict[str, str]:
    """Generate descriptive names for clusters based on query matching.

    Args:
        df: Clustered DataFrame with semantic similarity columns
        queries: List of query descriptions used for classification
        text_column: Column containing document text

    Returns:
        Dict mapping cluster_id to human-readable description

    """
    if "semantic_best_match" not in df.columns:
        msg = "semantic_best_match column not found. Run clustering with enable_semantic_clustering=True"
        raise ValueError(msg)

    descriptions = {}

    unique_clusters = set()
    for col in df.columns:
        if "cluster" in col.lower():
            unique_clusters.update(df[col].dropna().unique())

    if len(unique_clusters) == 0:
        return descriptions

    for cluster_id in sorted(unique_clusters, key=lambda x: (x is None, x)):
        mask = pd.Series([False] * len(df), index=df.index)

        for col in df.columns:
            if "cluster" in col.lower():
                mask |= df[col].astype(str) == str(cluster_id)

        cluster_df = df[mask]

        if cluster_df.empty:
            continue

        query_counts = cluster_df["semantic_best_match"].value_counts()
        top_query = query_counts.index[0] if len(query_counts) > 0 else "General"

        sample_texts = cluster_df[text_column].dropna().head(3).tolist()
        sample_sentences = [t[:100].replace("\n", " ") for t in sample_texts]

        descriptions[str(cluster_id)] = f"Cluster {cluster_id}: {top_query}" + (
            f"\nSample: {sample_sentences[0]}..." if sample_sentences else ""
        )

    return descriptions


def plot_method_comparison(
    df: pd.DataFrame,
    cluster_cols: list[str] | None = None,
    title: str | None = None,
) -> Any:
    """Compare clustering results across different methods.

    Args:
        df: Clustered DataFrame
        cluster_cols: List of cluster columns to compare (defaults to all *_cluster cols)
        title: Plot title

    Returns:
        Matplotlib figure object showing agreement between methods

    """
    import matplotlib.pyplot as plt

    if cluster_cols is None:
        cluster_cols = [
            col
            for col in df.columns
            if "cluster" in col.lower() and col != "semantic_best_match"
        ]

    cluster_cols = [c for c in cluster_cols if df[c].dtype.kind in "iufc"]

    if len(cluster_cols) < 2:
        msg = f"Need at least 2 cluster columns to compare, got {len(cluster_cols)}"
        raise ValueError(msg)

    from sklearn.metrics import adjusted_rand_score

    n_methods = len(cluster_cols)
    agreement_matrix = pd.DataFrame(
        index=cluster_cols,
        columns=cluster_cols,
        dtype=float,
    )

    for col1 in cluster_cols:
        for col2 in cluster_cols:
            if col1 == col2:
                agreement_matrix.loc[col1, col2] = 1.0
            else:
                clean_df = df[[col1, col2]].dropna()
                if len(clean_df) > 1:
                    score = adjusted_rand_score(
                        clean_df[col1].astype(int),
                        clean_df[col2].astype(int),
                    )
                    agreement_matrix.loc[col1, col2] = max(0, score)
                else:
                    agreement_matrix.loc[col1, col2] = 0.0

    fig, ax = plt.subplots(figsize=(max(8, n_methods * 1.5), max(6, n_methods * 1.2)))
    im = ax.imshow(agreement_matrix.values, cmap="RdYlBu", vmin=0, vmax=1)

    ax.set_xticks(range(n_methods))
    ax.set_yticks(range(n_methods))
    ax.set_xticklabels(cluster_cols, rotation=45, ha="right")
    ax.set_yticklabels(cluster_cols)

    plt.colorbar(im, ax=ax, label="Agreement (ARI)")

    for i in range(n_methods):
        for j in range(n_methods):
            color = "white" if agreement_matrix.values[i, j] > 0.7 else "black"
            ax.text(
                j,
                i,
                f"{agreement_matrix.values[i, j]:.2f}",
                ha="center",
                va="center",
                color=color,
            )

    ax.set_title(title or "Clustering Method Agreement (Adjusted Rand Index)")
    plt.tight_layout()
    return fig


def plot_cluster_vs_document_type(
    df: pd.DataFrame,
    method: str = "kmeans",
    title: str | None = None,
) -> Any:
    """Plot cluster distribution broken down by document type/description.

    Args:
        df: Clustered DataFrame
        method: Clustering method (e.g., "kmeans", "hierarchical")
        title: Plot title

    Returns:
        Matplotlib figure object showing document types per cluster

    """
    import matplotlib.pyplot as plt

    cluster_col = f"{method}_cluster"
    if cluster_col not in df.columns:
        msg = f"Cluster column '{cluster_col}' not found"
        raise ValueError(msg)

    if (
        "document_description" not in df.columns
        and "obscatalogmasteritem_displayname" not in df.columns
    ):
        msg = "Need 'document_description' or 'obscatalogmasteritem_displayname' column"
        return None

    doc_type_col = (
        "document_description"
        if "document_description" in df.columns
        else "obscatalogmasteritem_displayname"
    )

    cluster_df = df[[cluster_col, doc_type_col]].dropna()
    if len(cluster_df) == 0:
        return None

    cross_tab = pd.crosstab(
        cluster_df[cluster_col],
        cluster_df[doc_type_col].apply(lambda x: str(x)[:50]),
    )

    fig, ax = plt.subplots(figsize=(12, max(6, len(cross_tab) * 0.4)))
    cross_tab.plot(kind="bar", stacked=True, ax=ax, colormap="Set3")

    ax.set_xlabel(method.replace("_cluster", "").replace("_", " ").title())
    ax.set_ylabel("Document Count")
    ax.set_title(title or f"Cluster Distribution by Document Type ({method})")
    ax.legend(
        title=doc_type_col.replace("_", " ").title(),
        bbox_to_anchor=(1.02, 1),
        loc="upper left",
    )

    plt.tight_layout()
    return fig


def plot_semantic_query_breakdown(
    df: pd.DataFrame,
    queries: list[str],
    title: str | None = None,
) -> Any:
    """Plot how documents are distributed across semantic query matches.

    Args:
        df: Clustered DataFrame with semantic_best_match column
        queries: Original query descriptions
        title: Plot title

    Returns:
        Matplotlib figure object

    """
    import matplotlib.pyplot as plt

    if "semantic_best_match" not in df.columns:
        msg = "semantic_best_match column not found"
        raise ValueError(msg)

    match_counts = df["semantic_best_match"].value_counts()

    fig, ax = plt.subplots(figsize=(10, max(6, len(match_counts) * 0.4)))

    bars = ax.barh(range(len(match_counts)), match_counts.values)
    ax.set_yticks(range(len(match_counts)))
    ax.set_yticklabels([str(m)[:80] for m in match_counts.index])

    ax.set_xlabel("Number of Documents")
    ax.set_title(
        title or "Documents Matched to Query Descriptions (Semantic Similarity)"
    )

    for bar, count in zip(bars, match_counts.values, strict=False):
        ax.text(
            bar.get_width() + 0.1,
            bar.get_y() + bar.get_height() / 2,
            str(count),
            va="center",
        )

    plt.tight_layout()
    return fig
