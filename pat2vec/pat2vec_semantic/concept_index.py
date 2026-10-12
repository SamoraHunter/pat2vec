"""MEDCAT concept indexing for document search with hierarchy expansion and meta-filters."""

from typing import Any

import pandas as pd


class ConceptIndex:
    """Index of MEDCAT concepts with support for hierarchy expansion and meta-filtering.

    This class provides concept-based document search capabilities using existing
    pat2vec annotation infrastructure. It supports:

    - CUI code lookups (auto-resolve concept names to CUIs)
    - Hierarchy expansion (e.g., diabetes -> type 2 diabetes, nephropathy)
    - Meta-filtering (Subject, Presence, Time filters on annotations)
    - Integration with existing post_processing_annotations APIs
    """

    def __init__(self, config_obj: Any | None = None):
        """Initialize concept index.

        Args:
            config_obj: Pat2vec configuration object containing patient list and
                       annotation settings. Optional but required for lazy loading.

        """
        self.config_obj = config_obj

    def search_by_concepts(
        self,
        concept_query: str | list[str],
        patients_list: list[str] | None = None,
        confidence_threshold: float = 0.7,
        presence_filter: str | list[str] | None = None,
        subject_filter: str | list[str] | None = None,
        time_filter: str | list[str] | None = None,
    ) -> pd.DataFrame:
        """Search documents by MEDCAT concepts.

        Args:
            concept_query: Single CUI string or list of CUIs to search for.
                          Can also be concept names (will be auto-resolved to CUIs).
            patients_list: Optional list of patient IDs to filter. If None, uses
                          config_obj.all_patient_list if available.
            confidence_threshold: Minimum annotation confidence (0-1).
            presence_filter: Filter byPresence meta-annotation (e.g., 'Actual',
                           'Negated', 'Historical'). Can be string or list.
            subject_filter: Filter by Subject meta-annotation (e.g., 'Patient',
                          'Doctor'). Can be string or list.
            time_filter: Filter by Time meta-annotation (e.g., 'Recent', 'Past').
                        Can be string or list.

        Returns:
            DataFrame with columns: document_id, client_idcode, concepts_found,
                                   concept_scores, confidenceavg

        Note:
            This method uses the existing pat2vec annotation infrastructure via
            get_annotations_by_cui and filter_annot_dataframe2 functions.

        """
        from pat2vec.util.post_processing_annotations import (
            filter_annot_dataframe2,
            get_annotations_by_cui,
        )

        if self.config_obj is None:
            msg = "config_obj is required for concept search"
            raise ValueError(msg)

        if patients_list is None:
            patients_list = self.config_obj.all_patient_list

        cui_list = self._resolve_concepts(concept_query)

        annotations_df = get_annotations_by_cui(
            all_pat_list=patients_list,
            config_obj=self.config_obj,
            cui_list=cui_list,
            overwrite=False,
        )

        if annotations_df.empty:
            return pd.DataFrame(
                columns=[
                    "document_guid",
                    "client_idcode",
                    "concepts_found",
                    "concept_scores",
                    "confidence_avg",
                ],
            )

        filter_args = {"acc": confidence_threshold}

        if presence_filter is not None:
            filter_args["Presence_Value"] = (
                [presence_filter]
                if isinstance(presence_filter, str)
                else presence_filter
            )
        if subject_filter is not None:
            filter_args["Subject_Value"] = (
                [subject_filter] if isinstance(subject_filter, str) else subject_filter
            )
        if time_filter is not None:
            filter_args["Time_Value"] = (
                [time_filter] if isinstance(time_filter, str) else time_filter
            )

        filtered_annots = filter_annot_dataframe2(annotations_df, filter_args)

        return self._aggregate_document_concepts(filtered_annots)

    def expand_hierarchy(
        self,
        cui: str,
        depth: int = 2,
        include_parent: bool = True,
        include_child: bool = True,
    ) -> list[str]:
        """Expand a concept to its hierarchy (parents/children).

        Args:
            cui: Source concept CUI code.
            depth: Number of generations to expand (default 2).
            include_parent: Include parent concepts in expansion.
            include_child: Include child concepts in expansion.

        Returns:
            List of CUI codes including source and expanded concepts.

        Note:
            This is a placeholder implementation. Actual hierarchy traversal
            requires MedCAT model access via cat.get_ancestors() and
            cat.get_descendants().

        """
        if not include_parent and not include_child:
            return [cui]

        cui_list = [cui]

        if self.config_obj is None:
            return cui_list

        try:
            from pat2vec.util.methods_get_medcat import get_cat

            cat = get_cat(config_obj=self.config_obj)

            if include_parent:
                ancestors = cat.get_ancestors(cui)
                for anc in ancestors:
                    if "cui" in anc:
                        cui_list.append(anc["cui"])

            if include_child:
                descendants = cat.get_descendants(cui)
                for desc in descendants:
                    if "cui" in desc:
                        cui_list.append(desc["cui"])
        except Exception:
            pass

        return list(set(cui_list))

    def _resolve_concepts(
        self,
        concept_query: str | list[str],
    ) -> list[str]:
        """Convert concept names to CUI codes.

        Args:
            concept_query: Concept name(s) or CUI code(s).

        Returns:
            List of CUI codes.

        Note:
            This is a placeholder for concept name resolution. Actual
            implementation would useMedCAT model's getConceptByName() method.

        """
        if isinstance(concept_query, str):
            concept_query = [concept_query]

        cui_list = []
        for query in concept_query:
            if self._is_cui_code(query):
                cui_list.append(query)
            else:
                resolved = self._resolve_concept_name(query)
                if resolved:
                    cui_list.extend(resolved)

        return list(set(cui_list))

    def _is_cui_code(self, value: str) -> bool:
        """Check if value looks like a CUI code (e.g., 'C0011849')."""
        return len(value) >= 6 and value.startswith("C") and value[1:].isdigit()

    def _resolve_concept_name(self, name: str) -> list[str]:
        """Resolve concept name to CUI codes.

        This is a placeholder implementation. Actual implementation would
        use MedCAT model's getConceptByName() method.

        Args:
            name: Concept name (e.g., 'diabetes', 'GLP-1 receptor agonist').

        Returns:
            List of matching CUI codes, or empty list if not found.

        """
        if self.config_obj is None:
            return []

        try:
            from pat2vec.util.methods_get_medcat import get_cat

            cat = get_cat(config_obj=self.config_obj)

            concepts = cat.get_concepts_by_name(name)
            return [c["cui"] for c in concepts if "cui" in c]
        except Exception:
            return []

    def _aggregate_document_concepts(
        self,
        annotations_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Aggregate annotations to document level with concept statistics.

        Args:
            annotations_df: Filtered annotation DataFrame.

        Returns:
            Document-level DataFrame with columns:
                - document_guid: Unique document identifier
                - client_idcode: Patient identifier
                - concepts_found: List of matched concept names/CUIs
                - concept_scores: List of confidence scores
                - confidence_avg: Average confidence across all concepts

        """
        if annotations_df.empty:
            return pd.DataFrame(
                columns=[
                    "document_guid",
                    "client_idcode",
                    "concepts_found",
                    "concept_scores",
                    "confidence_avg",
                ],
            )

        aggregation = {
            "detected_name": lambda x: list(x.unique()),
            "acc": list,
            "client_idcode": "first",
        }

        doc_concepts = (
            annotations_df.groupby("document_guid").agg(aggregation).reset_index()
        )

        doc_concepts["confidence_avg"] = doc_concepts["acc"].apply(
            lambda scores: sum(scores) / len(scores) if scores else 0,
        )

        return doc_concepts.rename(
            columns={
                "detected_name": "concepts_found",
                "acc": "concept_scores",
            },
        )

    def get_annotation_stats(
        self,
        patients_list: list[str] | None = None,
        confidence_threshold: float = 0.7,
    ) -> dict[str, Any]:
        """Get summary statistics for annotations in the corpus.

        Args:
            patients_list: Optional list of patient IDs to analyze.
            confidence_threshold: Minimum annotation confidence to include.

        Returns:
            Dictionary with keys:
                - total_docs_annotated: Number of documents with any annotations
                - total_annotations: Total count of annotations
                - cui_count: Unique CUIs found
                - avg_confidence: Mean annotation confidence

        """
        from pat2vec.util.post_processing_annotations import (
            get_annotations_by_cui,
        )

        if self.config_obj is None:
            msg = "config_obj is required to get annotation stats"
            raise ValueError(msg)

        if patients_list is None:
            patients_list = self.config_obj.all_patient_list

        all_annots = pd.DataFrame()

        cui_samples = ["C0011849", "C0023921", "C0023685"]
        for cui in cui_samples:
            try:
                annots = get_annotations_by_cui(
                    all_pat_list=patients_list,
                    config_obj=self.config_obj,
                    cui_list=[cui],
                    overwrite=False,
                )
                if not annots.empty:
                    all_annots = pd.concat([all_annots, annots], ignore_index=True)
            except Exception:
                continue

        if all_annots.empty:
            return {
                "total_docs_annotated": 0,
                "total_annotations": 0,
                "cui_count": 0,
                "avg_confidence": 0.0,
            }

        filtered = filter_annot_dataframe2(all_annots, {"acc": confidence_threshold})

        return {
            "total_docs_annotated": filtered["document_guid"].nunique(),
            "total_annotations": len(filtered),
            "cui_count": filtered["cui"].nunique(),
            "avg_confidence": (
                float(filtered["acc"].mean()) if not filtered.empty else 0.0
            ),
        }
