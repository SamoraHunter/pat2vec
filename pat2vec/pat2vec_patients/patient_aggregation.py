"""Patient cohort aggregation for hybrid search results."""

from typing import Any

import pandas as pd


def aggregate_patients_with_hits(
    documents_df: pd.DataFrame,
    patients_col: str = "client_idcode",
    score_threshold: float = 0.5,
    min_docs: int = 1,
) -> pd.DataFrame:
    """Aggregate search results to patient level.

    Converts document-level search results to patient-level cohort statistics.

    Args:
        documents_df: Document DataFrame with search scores (keyword_score,
                     semantic_score, hybrid_score columns).
        patients_col: Column containing patient identifier.
        score_threshold: Minimum score for a document to count as a hit.
        min_docs: Minimum number of relevant documents per patient.

    Returns:
        DataFrame with columns:
            - patient_id: Patient identifier
            - docs_with_hits: Number of documents meeting threshold
            - max_score: Maximum hybrid score among hits
            - avg_score: Average score across hits
            - all_concepts: Aggregated concepts across patient's relevant docs

    Example:
        results = search_results.psearch.aggregate_hits(
            patients_col="client_idcode",
            score_threshold=0.6,
            min_docs=2
        )
        high_confidence_patients = results[results["docs_with_hits"] >= 2]

    """
    score_cols = [
        col
        for col in documents_df.columns
        if "_score" in col and col != "concept_scores"
    ]

    scored_df = documents_df.copy()

    for col in score_cols:
        scored_df[col] = pd.to_numeric(scored_df[col], errors="coerce").fillna(0)

    has_hits = scored_df["hybrid_score"] >= score_threshold
    if "hybrid_score" not in scored_df.columns and score_cols:
        has_hits = scored_df[score_cols[0]] >= score_threshold

    hits_df = scored_df[has_hits].copy()

    if hits_df.empty:
        return pd.DataFrame(
            columns=[
                patients_col,
                "docs_with_hits",
                "max_score",
                "avg_score",
            ],
        )

    aggregation = {
        patients_col: "first",
        documents_df.index.name or "index": "count",
    }

    for col in score_cols:
        aggregation[col] = ["max", "mean"]

    patient_agg = hits_df.groupby(patients_col).agg(aggregation)

    if hasattr(patient_agg.columns, "get_level_values"):
        patient_agg.columns = [
            "_".join(filter(None, col)).strip("_") for col in patient_agg.columns
        ]

    patient_agg = patient_agg.reset_index()
    patient_agg = patient_agg.rename(
        columns={
            patients_col: "patient_id",
            "index_count": "docs_with_hits",
        },
    )

    score_max_cols = [c for c in patient_agg.columns if "max" in c.lower()]
    score_mean_cols = [c for c in patient_agg.columns if "mean" in c.lower()]

    if score_max_cols:
        patient_agg["max_score"] = patient_agg[score_max_cols[0]]
    if score_mean_cols:
        patient_agg["avg_score"] = patient_agg[score_mean_cols[0]]

    if min_docs > 1:
        patient_agg = patient_agg[patient_agg["docs_with_hits"] >= min_docs]

    return patient_agg


class PatientAggregator:
    """Advanced patient aggregation with cohort analytics."""

    def __init__(self, documents_df: pd.DataFrame):
        """Initialize with search results DataFrame.

        Args:
            documents_df: Document-level search results with scores.

        """
        self.documents_df = documents_df

    def get_cohort_stats(
        self,
        patients_col: str = "client_idcode",
        score_threshold: float = 0.5,
    ) -> dict[str, Any]:
        """Get cohort-level statistics.

        Args:
            patients_col: Column with patient identifiers.
            score_threshold: Minimum hybrid_score for relevance.

        Returns:
            Dictionary with keys:
                - total_patients: All unique patients in corpus
                - patients_with_hits: Patients with at least one relevant doc
                - hit_rate: Fraction of patients with hits
                - avg_docs_per_hit_patient: Mean docs per patient
                - top_n_patients: List of (patient, score) tuples

        """
        scored_df = self.documents_df.copy()

        if "hybrid_score" not in scored_df.columns:
            score_cols = [c for c in scored_df.columns if "_score" in c]
            if score_cols:
                scored_df["hybrid_score"] = scored_df[score_cols[0]]
            else:
                scored_df["hybrid_score"] = 1.0

        scored_df["is_hit"] = scored_df["hybrid_score"] >= score_threshold
        scored_df = scored_df.drop_duplicates(subset=[patients_col, "document_guid"])

        total_patients = scored_df[patients_col].nunique()
        patients_with_hits = scored_df[scored_df["is_hit"]][patients_col].nunique()

        hit_patients_df = scored_df[scored_df["is_hit"]]

        docs_per_patient = hit_patients_df.groupby(patients_col).size()

        cohort_stats = {
            "total_patients": int(total_patients),
            "patients_with_hits": int(patients_with_hits),
            "hit_rate": (
                float(patients_with_hits / total_patients)
                if total_patients > 0
                else 0.0
            ),
            "avg_docs_per_hit_patient": (
                float(docs_per_patient.mean()) if len(docs_per_patient) > 0 else 0.0
            ),
        }

        top_patients = (
            hit_patients_df.groupby(patients_col)["hybrid_score"]
            .max()
            .nlargest(10)
            .to_dict()
        )
        cohort_stats["top_10_patients"] = list(top_patients.items())

        return cohort_stats

    def get_concept_coverage(
        self,
        annotations_df: pd.DataFrame | None = None,
        patients_list: list[str] | None = None,
    ) -> dict[str, Any]:
        """Get concept coverage statistics for hit patients.

        Args:
            annotations_df: Optional annotation DataFrame with 'cui', 'detected_name'.
            patients_list: List of patient IDs to analyze.

        Returns:
            Dictionary with concept coverage stats.

        """
        if annotations_df is None or annotations_df.empty:
            return {
                "total_concepts": 0,
                "unique_concepts": 0,
                "top_concepts": [],
            }

        scored_df = self.documents_df.copy()
        if "hybrid_score" not in scored_df.columns:
            score_cols = [c for c in scored_df.columns if "_score" in c]
            if score_cols:
                scored_df["hybrid_score"] = scored_df[score_cols[0]]

        hit_docs = scored_df[scored_df["hybrid_score"] >= 0.5]["document_guid"]

        doc_annots = annotations_df[annotations_df["document_guid"].isin(hit_docs)]

        if doc_annots.empty:
            return {
                "total_concepts": 0,
                "unique_concepts": 0,
                "top_concepts": [],
            }

        concept_counts = doc_annots.groupby("cui")["detected_name"].first().to_dict()
        doc_annots["cui"].value_counts()

        top_cuis = doc_annots.groupby("cui").size().nlargest(10).reset_index()
        top_concepts = []
        for _, row in top_cuis.iterrows():
            cui = row["cui"]
            name = concept_counts.get(cui, cui)
            count = int(row[0])
            top_concepts.append({"cui": cui, "name": name, "count": count})

        return {
            "total_concepts": len(doc_annots),
            "unique_concepts": doc_annots["cui"].nunique(),
            "top_concepts": top_concepts,
        }
