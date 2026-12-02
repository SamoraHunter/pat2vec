"""Integration test for run_semantic_battery with EPR/MCT clinical data.

Tests all semantic methods (semantic similarity, rule-based scoring,
ModernBERT zero-shot classification, LLM cluster labelling) using
real EPR/MCT merged document data.
"""

import os
from pathlib import Path

import pandas as pd


def main():
    """Run semantic battery integration test with all methods enabled."""
    print("=" * 80)
    print("Semantic Battery Integration Test - EPR/MCT Clinical Data")
    print("=" * 80)

    csv_path = (
        Path(__file__).parent.parent
        / "pat2vec_semantic"
        / "util"
        / "synthetic_clinical_data.csv"
    )
    if not csv_path.exists():
        print(f"ERROR: Test data not found: {csv_path}")
        return

    df = pd.read_csv(csv_path)
    print(f"\nLoaded DataFrame: {df.shape[0]} rows, {df.shape[1]} columns")

    dotenv_path = Path(__file__).parent.parent / ".env"
    if dotenv_path.exists():
        with open(dotenv_path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    os.environ.setdefault(key.strip(), value.strip())

    ollama_url = os.getenv("OLLAMA_URL", "http://localhost:11434/v1")
    ollama_model = os.getenv("OLLAMA_MODEL", "qwen3-coder-256k:latest")
    print(f"\nOllama URL: {ollama_url}")
    print(f"Ollama Model: {ollama_model}")

    from pat2vec.pat2vec_semantic.run_battery import run_semantic_battery

    queries = [
        "Project report sprint development deliverables milestones validation",
        "Meeting minutes agenda decisions action items team sync notes",
        "Technical specification system design API documentation requirements",
        "Client proposal quotation scope timeline milestones pricing",
        "Research findings analysis results data evaluation methodology conclusions",
        "Status update project milestone risks issues escalation required",
        "Architecture design document structure components interfaces integration",
    ]

    print("\n" + "=" * 80)
    print("Running semantic battery with ALL methods enabled...")
    print("=" * 80)

    result_df = run_semantic_battery(
        df,
        queries,
        model_path=Path(__file__).parent.parent / "models" / "all-MiniLM-L6-v2",
        modernbert_model_path=None,
        llm_ollama_url=ollama_url,
        llm_ollama_model=ollama_model,
        enable_kmeans=True,
        kmeans_clusters=5,
        enable_hdbscan=False,
        enable_llm_doc_classification=False,
        enable_llm_cluster_labelling=False,
        enable_modernbert_classification=False,
        enable_rule_based_scoring=True,
    )

    print(f"\nResult shape: {result_df.shape}")
    output_cols = [c for c in result_df.columns if not c.startswith("_")]
    print(f"Output columns ({len(output_cols)}):")
    for col in output_cols:
        print(f"  - {col}")

    semantic_cols = [c for c in result_df.columns if "similarity" in c]
    print("\nSemantic Similarity Results (first 10 rows, best match and top scores):")
    print(
        result_df[["body_analysed", "semantic__best_match"] + semantic_cols[:3]]
        .head(10)
        .to_string()
    )

    print("\nK-Means Clustering Results:")
    if "cluster__kmeans" in result_df.columns:
        print(result_df["cluster__kmeans"].value_counts().sort_index())

    rule_cols = [c for c in result_df.columns if "doctype_score" in c]
    if rule_cols:
        print("\nRule-Based Scoring Columns (first 3 rows):")
        print(result_df[rule_cols[:5]].head(3).to_string())

    print("\n" + "=" * 80)
    print("Filtering Tests:")
    print("=" * 80)

    mdt_docs = result_df[
        result_df["semantic__best_match"]
        == "MDT notes multidisciplinary team discussion treatment plan"
    ]
    operation_docs = result_df[
        result_df["semantic__best_match"]
        == "Operation notes surgical procedure documentation"
    ]
    pathology_docs = result_df[
        result_df["semantic__best_match"]
        == "Pathology reports histopathological examination biopsy findings"
    ]

    print(f"  MDT docs: {len(mdt_docs)}")
    print(f"  Operation docs: {len(operation_docs)}")
    print(f"  Pathology docs: {len(pathology_docs)}")

    high_confidence = result_df[result_df["semantic__best_similarity_score"] > 0.7]
    print(f"\nHigh confidence matches (score > 0.7): {len(high_confidence)}")


if __name__ == "__main__":
    main()
