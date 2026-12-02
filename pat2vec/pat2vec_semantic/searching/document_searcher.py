"""Unified document search API with simplified usage and query templates.

This module provides:
- DocumentSearcher: Simplified one-line search interface
- QueryTemplateBuilder: Natural language query generation
- Pre-configured document type presets for common clinical documents
"""

from typing import TYPE_CHECKING, Any, ClassVar

import pandas as pd

if TYPE_CHECKING:
    from .semantic_search import SemanticSearch


class DocumentSearcher:
    """Simplified API for document type discovery and semantic search.

    Provides a unified, easy-to-use interface that combines all search methods
    (semantic, keyword, hybrid) with sensible defaults and pre-configured
    document type presets.

    Examples:
        >>> from pat2vec.pat2vec_semantic import DocumentSearcher

        >>> searcher = DocumentSearcher.from_pat2vec(pat2vec_obj)
        >>> mdt_docs = searcher.find_documents("MDT notes", top_k=10)

        >>> results = searcher.search(
        ...     "diabetes GLP-1 receptor agonist",
        ...     method="hybrid",
        ...     confidence_threshold=0.7
        ... )

    """

    PRESETS: ClassVar[dict[str, list[str]]] = {
        "MDT notes": [
            "multidisciplinary team discussion consensus treatment plan",
            "tumour board meeting recommendations patient case review",
            "specialty team consensus opinion management plan",
        ],
        "Radiology reports": [
            "radiology report imaging finding examination interpretation",
            "accession number radiologist conclusion diagnostic assessment",
            "modality imaging study radiological evaluation",
        ],
        "Pathology reports": [
            "pathology report histopathological examination biopsy specimen",
            "diagnosis tumour grade stage histology findings",
            "specimen microscopic examination pathological diagnosis",
        ],
        "Operation notes": [
            "operation note surgical procedure performed anaesthesia incision",
            "operative time complications consent surgical technique",
            "laparoscopic open procedure surgical intervention",
        ],
        "Clinic letters": [
            "clinic letter outpatient consultation patient assessment",
            "treatment plan follow-up appointment advice discussion",
            "clinical review management recommendation conservative",
        ],
        "Methylation reports": [
            "methylation analysis MLPA testing methylation status",
            "genetics department pathogenic variant negative result",
            "hereditary cancer syndrome genetic testing report",
        ],
        "Discharge summaries": [
            "discharge summary admission description treatment course",
            "final diagnosis medications discharge instructions follow-up",
            "hospital stay summary summary of admission",
        ],
        "Referral letters": [
            "referral letter referral request reason for referral",
            "primary care specialist clinical information history",
            "urgent urgent-two-week-wait cancer suspicion",
        ],
    }

    def __init__(
        self,
        documents_df: pd.DataFrame | None = None,
        text_column: str = "body_analysed",
        embedding_col: str = "embedding",
        model_name: str = "all-MiniLM-L6-v2",
        force_cpu: bool = True,
    ):
        """Initialize document searcher.

        Args:
            documents_df: Document DataFrame to search. If None, must be set later
                        via from_pat2vec() or load_documents().
            text_column: Column containing document text for search.
            embedding_col: Column name for storing embeddings.
            model_name: Sentence-transformers model name.
            force_cpu: Force CPU inference (safer for production).

        """
        self.text_column = text_column
        self.model_name = model_name
        self.force_cpu = force_cpu
        self._semantic_searcher: SemanticSearch | None = None
        self._documents_df: pd.DataFrame | None = None

        if documents_df is not None:
            self.load_documents(documents_df, embedding_col=embedding_col)

    def load_documents(
        self,
        documents_df: pd.DataFrame,
        embedding_col: str = "embedding",
    ) -> "DocumentSearcher":
        """Load or reload documents for searching.

        Args:
            documents_df: Document DataFrame to index.
            embedding_col: Column containing pre-computed embeddings (optional).

        Returns:
            Self for method chaining.

        """
        self._documents_df = documents_df.copy()
        if TYPE_CHECKING:
            from .semantic_search import SemanticSearch
        else:
            from .semantic_search import SemanticSearch

        self._semantic_searcher = SemanticSearch(
            documents_df,
            text_column=self.text_column,
            embedding_col=embedding_col,
            model_name=self.model_name,
            force_cpu=self.force_cpu,
        )
        return self

    def find_documents(
        self,
        document_type: str | list[str],
        top_k: int = 10,
        confidence_threshold: float = 0.5,
        use_preset: bool = True,
    ) -> pd.DataFrame:
        """Find documents matching a specific type using semantic search.

        Args:
            document_type: Document type name (e.g., "MDT notes") or custom query.
                          If string, will use preset queries if available.
            top_k: Number of results to return.
            confidence_threshold: Minimum similarity score (0-1).
            use_preset: If True, uses pre-defined queries for known document types.

        Returns:
            DataFrame with matching documents and semantic scores.

        """
        if self._semantic_searcher is None or self._documents_df is None:
            msg = "Documents not loaded. Call load_documents() or from_pat2vec()"
            raise ValueError(msg)

        queries: list[str]
        if isinstance(document_type, str):
            if use_preset and document_type in self.PRESETS:
                queries = self.PRESETS[document_type]
            else:
                queries = [document_type]
        else:
            queries = document_type

        all_results = []
        for query in queries:
            results = self._semantic_searcher.search(query, top_k=top_k * 2)
            if not results.empty:
                all_results.append(results)

        if not all_results:
            cols = [*self._documents_df.columns.tolist(), "semantic_score"]
            return pd.DataFrame(columns=cols)

        combined = pd.concat(all_results, ignore_index=True)
        combined = combined.drop_duplicates(subset=[self.text_column])

        ranked = combined.nlargest(top_k * 2, "semantic_score")

        if confidence_threshold > 0:
            ranked = ranked[ranked["semantic_score"] >= confidence_threshold]

        return ranked.head(top_k)

    def search(
        self,
        query: str,
        method: str = "hybrid",
        top_k: int = 10,
        confidence_threshold: float = 0.5,
        **kwargs,
    ) -> pd.DataFrame:
        """Search documents using specified method.

        Args:
            query: Search query text.
            method: Search method - "semantic", "keyword", or "hybrid".
            top_k: Number of results to return.
            confidence_threshold:Minimum similarity/score threshold (0-1).
            **kwargs: Additional method-specific arguments.

        Returns:
            DataFrame with matching documents and relevance scores.

        """
        if self._semantic_searcher is None or self._documents_df is None:
            msg = "Documents not loaded. Call load_documents() or from_pat2vec()"
            raise ValueError(msg)

        from .hybrid_search import HybridSearch
        from .keyword_search import LocalKeywordSearch

        results_df: pd.DataFrame | None = None

        if method == "semantic":
            results_df = self._semantic_searcher.search(query, top_k=top_k)

        elif method == "keyword":
            keyword_searcher = LocalKeywordSearch(
                self._documents_df,
                text_column=self.text_column,
            )
            results_df = keyword_searcher.search(query, top_k=top_k)
            if not results_df.empty and "keyword_score" not in results_df.columns:
                results_df["semantic_score"] = results_df.get("score", 1.0)

        elif method == "hybrid":
            hybrid_kwargs: dict[str, Any] = {}
            if "concept_query" in kwargs:
                hybrid_kwargs["concept_query"] = kwargs["concept_query"]
            if "confidence_threshold" in kwargs:
                hybrid_kwargs["confidence_threshold"] = kwargs["confidence_threshold"]

            hybrid_searcher = HybridSearch(
                self._documents_df,
                text_column=self.text_column,
                model_name=self.model_name,
            )
            results_df = hybrid_searcher.search(
                query=query,
                methods=["keyword", "semantic"],
                weights={"keyword": 0.35, "semantic": 0.65},
                **hybrid_kwargs,
            )

        else:
            msg = f"Unknown method: {method}. Use 'semantic', 'keyword', or 'hybrid'."
            raise ValueError(msg)

        if results_df.empty:
            cols = [*self._documents_df.columns.tolist(), "semantic_score"]
            return pd.DataFrame(columns=cols)

        if confidence_threshold > 0:
            col = "semantic_score"
            if col not in results_df.columns:
                col = "score"
            results_df = results_df[results_df[col] >= confidence_threshold]

        return results_df.head(top_k)

    def find_similar_documents(
        self,
        document_indices: int | list[int],
        top_k: int = 10,
    ) -> pd.DataFrame:
        """Find documents similar to given document(s).

        Args:
            document_indices: Index or indices of seed documents.
            top_k: Number of similar documents to return.

        Returns:
            DataFrame with similar documents and similarity scores.

        """
        if self._semantic_searcher is None or self._documents_df is None:
            msg = "Documents not loaded. Call load_documents() or from_pat2vec()"
            raise ValueError(msg)

        results = self._semantic_searcher.find_similar_documents(
            doc_indices=document_indices,
            top_k=top_k,
        )

        return results.rename(columns={"similarity": "semantic_score"})

    @classmethod
    def from_pat2vec(cls, pat2vec_obj: Any) -> "DocumentSearcher":
        """Create DocumentSearcher from existing pat2vec object.

        Loads merged document dataframe automatically.

        Args:
            pat2vec_obj: Pat2Vec configuration/object instance.

        Returns:
            Initialized DocumentSearcher with pat2vec documents.

        """
        import pandas as pd

        from pat2vec.util.post_processing_build_methods import (
            build_merged_epr_mct_doc_df,
        )

        all_patient_list = getattr(pat2vec_obj, "all_patient_list", [])
        config_obj = getattr(pat2vec_obj, "config_obj", pat2vec_obj)

        if not all_patient_list:
            msg = "No patient list found in pat2vec object"
            raise ValueError(msg)

        merged_df_path = build_merged_epr_mct_doc_df(
            all_patient_list,
            config_obj,
            overwrite=False,
        )

        documents_df = pd.read_csv(merged_df_path)

        return cls(documents_df=documents_df)


class QueryTemplateBuilder:
    """Build semantic search queries from natural language descriptions.

    Generates structured query templates for document type discovery
    using domain-specific patterns and customizable parameters.

    Examples:
        >>> builder = QueryTemplateBuilder()
        >>> queries = builder.build_query("MDT notes", specialty="oncology")
        ['multidisciplinary team discussion oncology consensus', ...]

        >>> builder.add_template(
        ...     "lab_report",
        ...     ["{test_type} laboratory test result", "blood test {parameter} value"]
        ... )

    """

    def __init__(self):
        """Initialize query template builder with default templates."""
        self._templates: dict[str, list[str]] = {}

        self._default_templates = {
            "MDT notes": [
                "{specialty} multidisciplinary team discussion consensus",
                "tumour board meeting {specialty} recommendations",
                "multidisciplinary team {entity} management plan",
                "specialty team consensus opinion {condition}",
            ],
            "Radiology reports": [
                "{modality} radiology report imaging finding",
                "accession number radiologist interpretation conclusion",
                "{anatomy} radiological examination findings assessment",
                "imaging study {modality} diagnostic assessment",
            ],
            "Pathology reports": [
                "{specimen_type} pathology report histopathological",
                "biopsy specimen {anatomy} microscopic examination",
                "tumour grade stage histology diagnosis",
                "histopathological examination {specimen} findings",
            ],
            "Operation notes": [
                "{procedure_name} operation note surgical procedure",
                "operative time anaesthesia surgical technique {modality}",
                "{specialty} surgery complications consent",
                "laparoscopic open {procedure_name} intervention",
            ],
            "Clinic letters": [
                "outpatient clinic consultation {specialty} assessment",
                "follow-up appointment treatment plan advice discussion",
                "{specialty} review management conservative approach",
                "clinical review patient status recommendation",
            ],
            "Methylation reports": [
                "methylation analysis MLPA testing {gene_type}",
                "genetics department pathogenic variant result",
                "hereditary cancer syndrome {test_type} report",
                "methylation status {condition} genetic Testing",
            ],
        }

    def add_template(
        self,
        type_name: str,
        templates: list[str],
    ) -> "QueryTemplateBuilder":
        """Add custom query template for a document type.

        Args:
            type_name: Name of the document type.
            templates: List of template strings with placeholders like {specialty}.

        Returns:
            Self for method chaining.

        """
        self._templates[type_name] = list(templates)
        return self

    def build_query(
        self,
        document_type: str,
        **kwargs,
    ) -> list[str]:
        """Build semantic search queries from template.

        Replaces placeholders in templates with provided values.

        Args:
            document_type: Name of the document type (must have templates defined).
            **kwargs: Values to substitute in templates ({placeholder}).

        Returns:
            List of generated query strings.

        Example:
            >>> builder.build_query(
            ...     "Radiology reports",
            ...     modality="MRI",
            ...     anatomy="brain"
            ... )
            ['MRI radiology report imaging finding', 'brain radiological examination...']

        """
        templates = self._templates.get(document_type)
        if templates is None:
            templates = self._default_templates.get(document_type)

        if templates is None:
            msg = f"No templates defined for document type: {document_type}"
            raise ValueError(msg)

        queries = []

        for template in templates:
            if not kwargs:
                query = template
            else:
                try:
                    query = template.format(**kwargs)
                except KeyError as e:
                    placeholder = str(e).strip("'")
                    msg = f"Missing value for placeholder: {{{placeholder}}}"
                    raise ValueError(msg) from None
            queries.append(query)

        return queries

    def get_available_types(self) -> list[str]:
        """Get list of available document type names.

        Returns:
            List of template names that can be used with build_query().

        """
        all_types = set(self._templates.keys()) | set(self._default_templates.keys())
        return sorted(all_types)
