"""Simplified API for pat2vec project loading and build methods.

This module provides a high-level interface for loading existing pat2vec projects
and running extraction/build methods without needing to manually create config objects.
Users just point to their database file and work with the data.

Typical usage:

    from pat2vec.util.simplified_api import Pat2VecProject

    # Load an existing project from its database (no config needed!)
    p2v = Pat2VecProject.load_project("my_project/outputs/patients.sqlite")

    # Option 1: Read existing feature vectors
    features_df = p2v.get_features()

    # Option 2: Re-run feature extraction with current config
    num_processed = p2v.extract_features()

    # Option 3: Build merged document dataframe for semantic search
    docs_path = p2v.build_documents()
    docs_df = pd.read_csv(docs_path)

    # Option 4: Build merged annotation dataframe
    annots_path = p2v.build_annotations()

Workflow:
---------
1. **Load existing project**: Point to any database file - the API automatically
   loads configuration and sets up project structure.

2. **Extract features** (optional): Re-run pat2vec pipeline for new patients or updated configs.
   Uses the same patient list from the database and existing config.

3. **Build aggregates**: Create merged documents/annotations for downstream analysis.
   These outputs are CSV files in `merged_batches/` that work with DocumentSearcher.

4. **Semantic search**: Load extracted docs into DocumentSearcher for querying.

API Reference:
--------------
.. autoclass:: Pat2VecProject
    :members:

Integration with Semantic Search:
---------------------------------
The build methods output paths compatible with DocumentSearcher:

    from pat2vec.pat2vec_semantic import DocumentSearcher

    docs_path = p2v.build_documents()
    docs_df = pd.read_csv(docs_path)

    searcher = DocumentSearcher(documents_df=docs_df, text_column="body_analysed")
    results = searcher.find_documents("MDT notes", top_k=10)
"""

from pat2vec.util.simplified_api.pat2vec_project import Pat2VecProject

__all__ = ["Pat2VecProject"]
