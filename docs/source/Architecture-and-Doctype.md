# Architecture: Document Type Classification

## System Design Principles

### Cascade Scoring Philosophy

The system follows the principle of **"cheapest first, most expensive only when necessary"**:

```
Documents
    ↓
[Stage 1] Rule-Based Scoring (Milliseconds)
    ├─ Text cue matching (keywords in document)
    ├─ Regex pattern matching on metadata
    └─ Weighted combination → fused rule score

    ↓
[Stage 2] Embedding-Based Scoring (Seconds)
    ├─ Encode document text to vector
    ├─ Compute cosine similarity to query definition
    └─ Adaptive fusion of rule and embedding scores → final_score
       (rule weight clamped to [0.3, 0.7] from the two score means)

    ↓ (only docs whose final_score falls inside uncertain_band, default [0.25, 0.75])
[Stage 3] LLM Judge (Minutes, optional)
    ├─ Prompt local LLM with Yes/No question
    ├─ Extract evidence quote from response
    └─ Update final_score with LLM judgment

    ↓
Results: Scores, predictions, and stage info per query
```

### Template Deduplication

Clinical documents are often heavily templated, so many documents are exact
duplicates after normalization:

```python
from pat2vec.pat2vec_semantic.doctype.preprocessing import compute_text_hash

# Documents A and B are identical after normalization
# (lowercased, whitespace collapsed):
A = "Microbiology Report - Specimen: Urine\nOrganism: E. coli"
B = "microbiology report - specimen: urine organism: e. coli"

# compute_text_hash lowercases, collapses whitespace, then SHA256-hashes
compute_text_hash(A) == compute_text_hash(B)  # True

# Score only ONE representative per duplicate group,
# then propagate the score to all duplicates
```

**Performance impact**: only unique templates are scored; duplicate documents
reuse their representative's score.

## Component Architecture

### Core Modules

| Module | Purpose | Key Classes/Functions |
|--------|---------|----------------------|
| `queries.py` | Query definitions | `DocTypeQuery`, `classify_batch()` |
| `preprocessing.py` | Text normalization, deduplication | `DeduplicationManager`, `EmbeddingCache` |
| `rules.py` | Rule-based scoring | `compute_rule_scores()`, `fuse_rule_scores()` |
| `embed.py` | Dense embeddings | `DenseEmbedder`, `compute_embed_scores()` |
| `rerank.py` | LLM judge interface | `LLMJudge` class |
| `pipeline.py` | Orchestration | `classify_documents()` main function |
| `evaluate.py` | Metrics & calibration | `evaluate()`, `print_evaluation_report()` |
| `discover.py` | Type discovery | `discover_types()`, `cluster_to_query()` |

### Data Flow

```
Input: DataFrame with columns [document_guid, body_analysed, document_description]
    ↓
Build Deduplication Index (SHA256 hash → cluster)
    ├─ Track which docs belong to each template
    └─ Identify one representative per cluster

For each Query:
    Stage 1: Rules
        ├─ Match text_cues in document text
        ├─ Match regex patterns on description
        └─ Fuse scores → rule_score

    Stage 2: Embeddings
        ├─ Load/retrieve cached embedding for each doc
        ├─ Encode query definition + aliases
        ├─ Cosine similarity → embed_score
        └─ Adaptive fusion with rules → final score
           (rule weight clamped to [0.3, 0.7] from score means)

    Stage 3 (optional): LLM Judge
        ├─ Identify docs in uncertain band [0.25, 0.75]
        ├─ Send prompt to local Ollama/vLLM
        └─ Update scores with LLM evidence

Save Results:
    ├─ doctype_score__<name> column (float)
    ├─ doctype_pred__<name> column (bool @ 0.5 threshold)
    └─ checkpoint for resume capability

Output:
    ├─ DataFrame with new score columns
    └─ Report dict with stats per query/stage
```

### Caching Strategy

**Embedding Cache** (`cache_dir/embeddings/`)
- Key: `embed_{doc_id}_{model_name}.pickle`
- Value: `(sha256_text_hash, embedding_vector)`
- Never stores raw text (privacy-safe)
- Pickle format for fast I/O

**Checkpoint File** (`cache_dir/doctype_checkpoint.pickle`)
- Stores deduplication index (`_exact_hashes`, `_doc_to_exact_hash`)
- List of completed document indices
- Enables resume-after-interrupt

## Performance Characteristics

### Time Complexity

| Operation | Complexity | Notes |
|-----------|------------|-------|
| Template deduplication | O(n) | Single pass per document |
| Rule scoring | O(n × m) | n=docs, m=cues per query |
| Embedding encoding | O(n × d × k) | n=docs, d=model dim, k=batches |
| LLM judge | O(u × t) | u=uncertain docs in the band, t=LLM latency |

### Space Complexity

| Component | Memory Usage |
|-----------|-------------|
| Embedding cache | ~1.5 MB per 1,000 docs (384-dim float vectors) |
| Deduplication index | ~1 KB per 1,000 docs (hash strings) |
| Results DataFrame | O(n × q) columns (q=queries) |

### Runtime Expectations

For a single query over ~10,000 documents:

- Rules: fast (sub-second to seconds depending on cue count)
- Embeddings: dominated by model inference on first run; near-instant when
  served from the embedding cache
- LLM judge (if enabled): dominates total runtime, since each uncertain
  document requires a full LLM call

**Scalability tips**:
- Use `verbosity=1` for minimal overhead
- Enable deduplication (automatic)
- Cache embeddings between runs
- Limit LLM judge to only critical documents

## Scalability Patterns

### Batch Processing

For millions of documents:

```python
# Split into chunks, process independently
chunk_size = 50_000
for i in range(0, len(df), chunk_size):
    df_chunk = df.iloc[i : i + chunk_size]
    result_chunk, _ = classify_documents(
        df=df_chunk, queries=queries, config={"cache_dir": f"/tmp/cache_batch_{i}"}
    )
    # Append results

# Then merge all batches
```

### Distributed Processing

Each query can be processed independently:

```python
from multiprocessing import Pool


def process_query(query):
    result, _ = classify_documents(df=dfd, queries=[query])
    return result


with Pool(processes=4) as pool:
    results_list = pool.map(process_query, list_of_queries)
```

## Error Handling

### Network Failures (LLM Judge)

```python
try:
    response = requests.post(url, json=prompt)
except requests.exceptions.RequestException:
    logger.warning("LLM unavailable, returning 0.5")
    score = 0.5
```

### Missing Local Models

```python
if model_path is None:
    msg = (
        f"Model '{model_name}' not found locally.\n"
        "Available local models: all-MiniLM-L6-v2"
    )
    raise RuntimeError(msg)
```

### Cache Corruption

```python
try:
    emb = pickle.loads(cache_file.read_bytes())
except Exception:
    return None  # Re-compute on cache miss
```

## Configuration Reference

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `embed_model` | str | "sentence-transformers/all-MiniLM-L6-v2" | Model name/path for embeddings |
| `judge_mode` | str | "none" | LLM judge: none/cross_encoder/llm |
| `cache_dir` | Path | "/tmp/pat2vec_cache" | Cache directory path |
| `uncertain_band` | list[float] | [0.25, 0.75] | Score range for LLM review |
| `verbosity` | int | 1 | 0=silent, 1=summary, 2+=progress bars |

## Testing Strategy

### Unit Tests Coverage

All tests live in `pat2vec/tests/test_doctype_pipeline.py`:

| Test Class | Covers |
|------------|--------|
| `TestDocTypeQuery` | Query creation and validation |
| `TestDocTypePipeline` | End-to-end classification |
| `TestRules` | Rule-based scoring |
| `TestEmbeddings` | Embedding scoring |
| `TestPreprocessing` | Normalization and deduplication |
| `TestEmbeddingCachePrivacy` | Cache stores vectors only, no raw text |
| `TestDeduplicationPropagation` | Scores propagate to duplicate documents |
| `TestScoreFusion` | Rule + embedding score fusion |
| `TestLLMJudge` | LLM judge modes |
| `TestResumeAfterInterrupt` | Checkpoint/resume functionality |

### Integration Tests

- Synthetic dataset via `generate_synthetic_documents(n_docs=50, seed=42)`
- Deduplication propagation and score fusion evaluated end-to-end
- Resume test: interrupt and continue via checkpoint file

## Future Enhancements

| Priority | Feature | Impact |
|----------|---------|--------|
| **High** | Vectorized scoring (replace iterrows) | 10-100x speedup |
| **High** | MinHash for near-duplicates | Better template detection |
| **Medium** | Configurable fusion weights | Better accuracy tuning |
| **Medium** | Supervised fine-tuning after labeling | Improved performance |
| **Low** | Distributed embedding computation | Scale to millions |
