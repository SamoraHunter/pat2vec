"""Full semantic battery test on synthetic clinical data.

Tests ALL methods from run_battery.py including:
- Semantic similarity (sentence-transformers)
- Rule-based scoring
- ModernBERT zero-shot classification
- LLM cluster labelling via Ollama

Loads OLLAMA_URL and OLLAMA_MODEL from .env file.
"""

import os
from pathlib import Path
import sys
import time

import pandas as pd

# Set up logging for verbose output
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
    stream=sys.stdout,
)

project_root = Path(__file__).resolve().parents[2]
env_path = project_root / ".env"

print("=" * 80)
print("STEP 1: Loading environment configuration from .env file")
print("=" * 80)

# Load environment variables from .env file
if env_path.exists():
    with open(env_path) as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                value = value.strip().strip('"').strip("'")
                os.environ.setdefault(key.strip(), value)
    print(f"[OK] Loaded .env file from: {env_path}")
else:
    print(f"[WARN] .env file not found at: {env_path}")

print("\n" + "=" * 80)
print("STEP 2: Loading synthetic clinical data")
print("=" * 80)

csv_path = (
    project_root
    / "pat2vec"
    / "pat2vec_semantic"
    / "util"
    / "synthetic_clinical_data.csv"
)
print(f"[INFO] Looking for CSV at relative path: {csv_path}")
print(f"[INFO] Absolute path: {csv_path.resolve()}")

df = pd.read_csv(csv_path)
print(f"[OK] Loaded DataFrame: {df.shape[0]} rows, {df.shape[1]} columns")
print(f"[INFO] Columns: {', '.join(df.columns[:5])}...")

# Sample data for testing
dfd = df.sample(min(200, len(df)), random_state=42)
print(f"[OK] Sampled for testing: {len(dfd)} rows (random seed 42)")

print("\n" + "=" * 80)
print("STEP 3: Loading Ollama configuration from .env")
print("=" * 80)

ollama_url = os.getenv("OLLAMA_URL", "http://localhost:11434/v1")
ollama_model = os.getenv("OLLAMA_MODEL", "qwen3-coder-256k:latest")

if ollama_url.endswith("/v1"):
    ollama_url_base = ollama_url[:-3]
else:
    ollama_url_base = ollama_url

print(f"[OK] Ollama URL (from .env): {ollama_url}")
print(f"[OK] Ollama Model (from .env): {ollama_model}")
print(f"[INFO] Ollama Base URL (stripped /v1): {ollama_url_base}")

# Test Ollama connection
try:
    import requests

    print("[DEBUG] Testing Ollama connection...")
    response = requests.get(f"{ollama_url_base}/api/tags", timeout=10)
    if response.status_code == 200:
        models_data = response.json()
        available_models = []
        if "models" in models_data:
            available_models = [m["name"] for m in models_data.get("models", [])]
        elif isinstance(models_data, list):
            available_models = [
                m.get("name") for m in models_data if isinstance(m, dict)
            ]
        print(
            f"[OK] Ollama connection successful. Available models: {available_models[:5]}"
        )
    else:
        print(f"[WARN] Ollama API returned status {response.status_code}")
except Exception as e:
    print(f"[WARN] Could not verify Ollama connection: {e}")

print("\n" + "=" * 80)
print("STEP 4: Building semantic queries for document classification")
print("=" * 80)

queries = [
    "Project report sprint development deliverables milestones validation",
    "Meeting minutes agenda decisions action items team sync notes",
    "Technical specification system design API documentation requirements",
    "Client proposal quotation scope timeline milestones pricing",
    "Research findings analysis results data evaluation methodology conclusions",
    "Status update project milestone risks issues escalation required",
    "Architecture design document structure components interfaces integration",
]

print(f"[OK] Loaded {len(queries)} semantic queries:")
for i, q in enumerate(queries):
    print(f"  [{i}] {q}")

print("\n" + "=" * 80)
print("STEP 5: Configuring embedding model")
print("=" * 80)

model_path = project_root / "models" / "all-MiniLM-L6-v2"
print(f"[INFO] Looking for model at relative path: {model_path}")
print(f"[INFO] Absolute path: {model_path.resolve()}")

if model_path.exists():
    print(f"[OK] Model directory found")
else:
    print(f"[WARN] Model not found at expected location, will use fallback")

print("\n" + "=" * 80)
print("STEP 6: Starting semantic battery with ALL methods enabled")
print("=" * 80)

from pat2vec import run_semantic_battery

# Enable all classification and clustering methods
method_config = {
    "enable_kmeans": True,
    "kmeans_clusters": 5,
    "enable_hdbscan": True,
    "enable_llm_doc_classification": False,  # Very slow
    "enable_llm_cluster_labelling": True,
    "enable_modernbert_classification": True,
    "enable_rule_based_scoring": True,
}

method_list = [
    k.replace("enable_", "").replace("_", " ")
    for k, v in method_config.items()
    if v and isinstance(v, bool)
]
print(f"[INFO] Enabled methods: {', '.join(method_list)}")
if method_config.get("kmeans_clusters"):
    print(f"[INFO] K-means clusters: {method_config['kmeans_clusters']}")

print("\n" + "=" * 80)
print("STARTING RUN SEMANTIC BATTERY...")
print("=" * 80)

start_time = time.time()

result_df = run_semantic_battery(
    dfd,
    queries,
    model_path=str(model_path),
    modernbert_model_path=None,
    llm_ollama_url=ollama_url_base,
    llm_ollama_model=ollama_model,
    enable_kmeans=True,
    kmeans_clusters=5,
    enable_hdbscan=True,
    enable_llm_doc_classification=False,  # very slow.
    enable_llm_cluster_labelling=True,
    enable_modernbert_classification=True,
    enable_rule_based_scoring=True,
)

elapsed = time.time() - start_time

print(f"\n[OK] Semantic battery completed in {elapsed:.2f} seconds")
print(f"[INFO] Result shape: {result_df.shape}")
print(f"[INFO] Total columns: {len(result_df.columns)}")

print("\n" + "=" * 80)
print("STEP 7: Document Type Filtering Analysis")
print("=" * 80)

sprint_docs = result_df[
    result_df["semantic__best_match"]
    == "Sprint report agile development methodology deliverables progress metrics"
]
meeting_docs = result_df[
    result_df["semantic__best_match"]
    == "Meeting minutes agenda items decisions action items team sync notes"
]
spec_docs = result_df[
    result_df["semantic__best_match"]
    == "Technical specification system design API documentation requirements"
]
proposal_docs = result_df[
    result_df["semantic__best_match"]
    == "Client proposal quotation scope of work timeline milestones pricing"
]

print("[OK] Document type filtering complete")
print(f"  - Sprint reports: {len(sprint_docs)} documents")
print(f"  - Meeting minutes: {len(meeting_docs)} documents")
print(f"  - Technical specs: {len(spec_docs)} documents")
print(f"  - Client proposals: {len(proposal_docs)} documents")

print("\n" + "=" * 80)
print("STEP 8: High Confidence Match Filtering (score > 0.7)")
print("=" * 80)

high_confidence = result_df[result_df["semantic__best_similarity_score"] > 0.7]
print(f"[OK] Found {len(high_confidence)} high confidence matches (>0.7)")

if len(high_confidence) > 0:
    print("\nTop 5 high confidence matches:")
    for idx, row in high_confidence.head(5).iterrows():
        print(
            f"  [{row['semantic__best_match']}] Score: {row['semantic__best_similarity_score']:.4f}"
        )
        print(f"      Text preview: {row['body_analysed'][:80]}...")

print("\n" + "=" * 80)
print("STEP 9: Clustering Results")
print("=" * 80)

if "cluster__kmeans" in result_df.columns:
    print("[OK] K-Means clustering results:")
    cluster_counts = result_df["cluster__kmeans"].value_counts().sort_index()
    for cluster_id, count in cluster_counts.items():
        print(f"  Cluster {cluster_id}: {count} documents")

if "llm__cluster_name" in result_df.columns:
    print("\n[OK] LLM Cluster labelling results:")
    unique_labels = result_df["llm__cluster_name"].dropna().unique()
    for i, label in enumerate(unique_labels):
        preview = str(label)[:100]
        print(f"  [Cluster {i}] {preview}...")

print("\n" + "=" * 80)
print("STEP 10: Rule-Based Scoring Analysis")
print("=" * 80)

rule_cols = [c for c in result_df.columns if "doctype_score" in c]
if rule_cols:
    print(f"[OK] Found {len(rule_cols)} rule-based scoring columns:")
    print("\nFirst 3 rows (top 5 rule scores):")
    print(result_df[rule_cols[:5]].head(3).to_string())

print("\n" + "=" * 80)
print("STEP 11: Semantic Classification Results")
print("=" * 80)

if "semantic__classification" in result_df.columns:
    print("[OK] Semantic classification applied:")
    for idx, row in result_df.head(5).iterrows():
        print(
            f"  Doc {idx}: {row['semantic__classification']} (confidence: {row['semantic__confidence']:.4f})"
        )

print("\n" + "=" * 80)
print("STEP 12: Best Match Distribution Summary")
print("=" * 80)

if "semantic__best_match" in result_df.columns:
    match_dist = result_df["semantic__best_match"].value_counts()
    print("[OK] Document type distribution:")
    for doc_type, count in match_dist.items():
        pct = (count / len(result_df)) * 100
        bar_len = int(pct / 5)
        bar = "#" * bar_len
        print(f"  [{doc_type[:40]:<40}] {count:>3} ({pct:5.1f}%) {bar}")

print("\n" + "=" * 80)
print("STEP 13: Final Output Summary")
print("=" * 80)

output_cols = [c for c in result_df.columns if not c.startswith("_")]
print(f"[OK] Total output columns ({len(output_cols)}):")
for col in output_cols:
    print(f"  - {col}")

print("\n" + "=" * 80)
print("TEST COMPLETE!")
print("=" * 80)

import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
    stream=sys.stdout,
)

if __name__ == "__main__":
    import logging
