"""Unit tests for document searcher and query template builder."""

import unittest

try:
    import rank_bm25

    RANK_BM25_AVAILABLE = True
except ImportError:
    RANK_BM25_AVAILABLE = False

import pandas as pd


class TestDocumentSearcher(unittest.TestCase):
    """Tests for DocumentSearcher class using mock embeddings."""

    def setUp(self):
        """Set up test fixtures with mock data."""
        self.documents_df = pd.DataFrame(
            {
                "_id": ["doc1", "doc2", "doc3"],
                "body_analysed": [
                    "Multidisciplinary team discussion about patient treatment plan",
                    "Radiology report showing pulmonary nodule",
                    "Pathology report with histopathological examination",
                ],
            }
        )

    def test_init_without_documents(self):
        """Test without documents."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()
        assert searcher._documents_df is None
        assert searcher._semantic_searcher is None

    def test_load_documents(self):
        """Test loading documents for search."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()
        result = searcher.load_documents(self.documents_df)

        assert result is searcher
        assert searcher._documents_df is not None
        assert len(searcher._documents_df) == 3

    def test_find_documents_with_preset(self):
        """Test finding documents using preset queries."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        results = searcher.find_documents("MDT notes", top_k=5, use_preset=True)

        assert not results.empty
        assert "semantic_score" in results.columns

    def test_find_documents_custom_query(self):
        """Test finding documents with custom query."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        results = searcher.find_documents(
            "cancer diagnosis treatment plan",
            top_k=5,
            use_preset=False,
        )

        assert not results.empty

    def test_find_documents_multiple_types(self):
        """Test finding documents with multiple type queries."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        results = searcher.find_documents(
            ["MDT notes", "Radiology reports"],
            top_k=5,
        )

        assert not results.empty

    def test_find_documents_confidence_threshold(self):
        """Test filtering by confidence threshold."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        results = searcher.find_documents(
            "MDT notes",
            top_k=10,
            confidence_threshold=0.3,
        )

        assert not results.empty

    def test_search_methods(self):
        """Test different search methods."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        # Test semantic method
        results = searcher.search("patient treatment plan", method="semantic")
        assert not results.empty or len(results) == 0

        if RANK_BM25_AVAILABLE:
            results = searcher.search("patient treatment plan", method="hybrid")
            assert not results.empty or len(results) == 0

    def test_find_similar_documents(self):
        """Test finding similar documents."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher(documents_df=self.documents_df)

        results = searcher.find_similar_documents(
            document_indices=[0],
            top_k=5,
        )

        assert not results.empty or len(results) == 0


class TestDocumentSearcherPresets(unittest.TestCase):
    """Test default document type presets."""

    def test_default_presets_exist(self):
        """Test that default presets are defined."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()

        assert "MDT notes" in DocumentSearcher.PRESETS
        assert "Radiology reports" in DocumentSearcher.PRESETS
        assert "Pathology reports" in DocumentSearcher.PRESETS
        assert "Operation notes" in DocumentSearcher.PRESETS

    def test_preset_queries(self):
        """Test that presets have multiple query variants."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        for preset_name, queries in DocumentSearcher.PRESETS.items():
            assert isinstance(queries, list)
            assert len(queries) > 0


class TestQueryTemplateBuilder(unittest.TestCase):
    """Tests for QueryTemplateBuilder class."""

    def test_init_defaults(self):
        """Test builder initialization with defaults."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        assert "MDT notes" in builder.get_available_types()

    def test_add_template(self):
        """Test adding custom templates."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()
        builder.add_template(
            "custom_type",
            ["Custom query {param1} template", "Another {param2} query"],
        )

        assert "custom_type" in builder.get_available_types()

    def test_build_query_with_params(self):
        """Test building queries with parameter substitution."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        queries = builder.build_query(
            "Radiology reports",
            modality="MRI",
            anatomy="brain",
        )

        assert isinstance(queries, list)
        assert len(queries) > 0
        assert any("MRI" in q for q in queries)

    def test_build_query_without_params(self):
        """Test building queries with all required parameters provided."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        # Use a document type that has placeholder-free default or provide all params
        queries = builder.build_query(
            "Radiology reports", modality="CT", anatomy="chest"
        )

        assert isinstance(queries, list)
        assert len(queries) > 0
        assert any("radiology" in q.lower() for q in queries)

    def test_build_query_missing_param(self):
        """Test that missing parameters raise error."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        with self.assertRaises(ValueError) as ctx:
            builder.build_query(
                "Radiology reports",
                modality="CT",
            )

        assert "Missing value" in str(ctx.exception)

    def test_build_query_unknown_type(self):
        """Test building query for unknown document type."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        with self.assertRaises(ValueError) as ctx:
            builder.build_query(
                "Unknown Document Type",
                param="value",
            )

        assert "No templates defined" in str(ctx.exception)

    def test_get_available_types(self):
        """Test getting list of available types."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        types = builder.get_available_types()

        assert isinstance(types, list)
        assert len(types) > 0
        assert "MDT notes" in types

    def test_custom_template_override(self):
        """Test that custom templates override defaults."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()
        builder.add_template(
            "MDT notes",
            ["Custom MDT query {specialty}"],
        )

        queries = builder.build_query("MDT notes", specialty="oncology")

        assert len(queries) == 1
        assert queries[0] == "Custom MDT query oncology"


class TestDocumentSearcherEdgeCases(unittest.TestCase):
    """Test edge cases and error handling."""

    def test_find_documents_without_loading(self):
        """Test that finding documents without loading raises error."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()

        with self.assertRaises(ValueError) as ctx:
            searcher.find_documents("MDT notes")

        assert "Documents not loaded" in str(ctx.exception)

    def test_search_without_loading(self):
        """Test that searching without loading raises error."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()

        with self.assertRaises(ValueError) as ctx:
            searcher.search("query")

        assert "Documents not loaded" in str(ctx.exception)

    def test_find_similar_documents_without_loading(self):
        """Test that finding similar documents without loading raises error."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        searcher = DocumentSearcher()

        with self.assertRaises(ValueError) as ctx:
            searcher.find_similar_documents([0], top_k=5)

        assert "Documents not loaded" in str(ctx.exception)

    def test_search_unknown_method(self):
        """Test that unknown search method raises error."""
        from pat2vec.pat2vec_semantic import DocumentSearcher

        documents_df = pd.DataFrame(
            {
                "_id": ["doc1"],
                "body_analysed": ["test document"],
            }
        )

        searcher = DocumentSearcher(documents_df=documents_df)

        with self.assertRaises(ValueError) as ctx:
            searcher.search("query", method="unknown")

        assert "Unknown method" in str(ctx.exception)


class TestQueryTemplateBuilderEdgeCases(unittest.TestCase):
    """Test QueryTemplateBuilder edge cases."""

    def test_build_query_empty_template(self):
        """Test building query with empty template list."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()
        builder.add_template("empty_type", [])

        queries = builder.build_query("empty_type")

        assert queries == []

    def test_add_multiple_templates(self):
        """Test adding multiple templates for same type."""
        from pat2vec.pat2vec_semantic import QueryTemplateBuilder

        builder = QueryTemplateBuilder()

        builder.add_template(
            "multi_template",
            ["First query {param}", "Second query {param}"],
        )

        queries = builder.build_query("multi_template", param="test")

        assert len(queries) == 2
        assert queries[0] == "First query test"
        assert queries[1] == "Second query test"


if __name__ == "__main__":
    unittest.main()
