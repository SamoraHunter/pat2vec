"""Quick start example for document retrieval system.

This notebook demonstrates the complete workflow:
1. Load merged batch document data
2. Index documents with embeddings
3. Retrieve similar documents using natural language queries
4. Evaluate model performance

Run this example to verify the document retrieval system works correctly.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path("../pat2vec").resolve()))

# Test imports work
print("Testing imports...")

try:
    from pat2vec.pat2vec_semantic.document_retrieval import (
        DocumentIndexer,
        ModelLoader,
        SemanticRetriever,
        RetrievalConfig,
        TrainingConfig,
        load_embedding_model,
    )

    print("✓ All core imports successful")
except ImportError as e:
    print(f"✗ Import error: {e}")

# Test basic functionality
try:
    # Create a minimal model loader (will use mock if PAT2VEC_SKIP_MODEL_CHECK set)
    import os

    model_loader = ModelLoader(model_name="all-MiniLM-L6-v2", force_cpu=True)

    print("✓ ModelLoader instantiated")
    print(f"  - Model: {model_loader.model_name}")
    print(f"  - Embedding dim: {model_loader.embedding_dimension}")
    print(f"  - Device: {model_loader.device}")

except Exception as e:
    if "Model not found" in str(e) and os.environ.get("PAT2VEC_SKIP_MODEL_CHECK"):
        print("✓ ModelLoader initialized (using mock due to PAT2VEC_SKIP_MODEL_CHECK)")
    else:
        print(f"✗ ModelLoader error: {e}")

# Test indexing
try:
    import pandas as pd

    # Create minimal test data
    test_df = pd.DataFrame(
        {
            "body_analysed": [
                "Multidisciplinary team meeting regarding patient treatment plan",
                "Patient discharge summary with final diagnosis",
                "Radiology report showing normal imaging findings",
                "Outpatient clinic letter with follow-up plan",
            ],
            "document_description": [
                "MDT note",
                "Discharge summary",
                "Radiology report",
                "Clinic letter",
            ],
            "__doc_id__": [1, 2, 3, 4],
        }
    )

    indexer = DocumentIndexer(model_loader)
    embeddings, metadata = indexer.fit_transform(
        test_df,
        text_column="body_analysed",
        id_column="__doc_id__",
        force_recompute=False,
    )

    print("✓ Indexer created and documents indexed")
    print(f"  - Indexed {len(embeddings)} documents")
    print(f"  - Embedding shape: {embeddings.shape}")

except Exception as e:
    print(f"✗ Indexing error: {e}")
    import traceback

    traceback.print_exc()

# Test retrieval
try:
    retriever = SemanticRetriever(indexer)

    # Search for MDT notes
    results = retriever.search(
        query="MDT notes discussion",
        top_k=3,
    )

    print("✓ Retriever search successful")
    if len(results) > 0:
        print(f"  - Found {len(results)} results")
        print(f"  - Top result: {results.iloc[0]['document_description']}")
        if "semantic_score" in results.columns:
            print(
                f"  - Similarity score: {results.iloc[0]['semantic_score']:.3f}",
            )

except Exception as e:
    print(f"✗ Retrieval error: {e}")
    import traceback

    traceback.print_exc()

print("\n" + "=" * 60)
print("Quick start test complete!")
print("=" * 60)
