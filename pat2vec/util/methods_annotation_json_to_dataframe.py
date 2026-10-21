import logging
from collections.abc import Iterable
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

NAN = np.nan


def _columns(time_column: str, guid_column: str) -> list[str]:
    """Build the output column list once (previously duplicated 3x)."""
    target_guid = "document_guid" if guid_column == "id" else guid_column
    return [
        "client_idcode",
        time_column,
        "pretty_name",
        "cui",
        "type_ids",
        "types",
        "source_value",
        "detected_name",
        "acc",
        "context_similarity",
        "start",
        "end",
        "icd10",
        "ontologies",
        "snomed",
        "id",
        "Time_Value",
        "Time_Confidence",
        "Presence_Value",
        "Presence_Confidence",
        "Subject_Value",
        "Subject_Confidence",
        "text_sample",
        "full_doc",
        target_guid,
    ]


def parse_meta_anns(meta_anns: dict[str, Any]) -> dict[str, Any]:
    """Parse Time / Presence / Subject(/Experiencer) meta-annotations."""
    keys = (
        "Time_Value",
        "Time_Confidence",
        "Presence_Value",
        "Presence_Confidence",
        "Subject_Value",
        "Subject_Confidence",
    )
    return dict(zip(keys, _meta_tuple(meta_anns), strict=False))


def _meta_tuple(meta_anns: dict[str, Any]) -> tuple:
    """Tuple version of parse_meta_anns (no intermediate dict per entity)."""
    t = meta_anns.get("Time") or {}
    p = meta_anns.get("Presence") or {}
    s = meta_anns.get("Subject/Experiencer") or {}
    if s.get("value") is None:
        s = meta_anns.get("Subject") or {}
    return (
        t.get("value"),
        t.get("confidence"),
        p.get("value"),
        p.get("confidence"),
        s.get("value"),
        s.get("confidence"),
    )


def json_to_rows(
    json_data: dict[str, Any],
    doc: pd.Series,
    current_pat_client_id_code: str,
    full_doc: bool = False,
    window: int = 300,
    text_column: str = "body_analysed",
    time_column: str = "updatetime",
    guid_column: str = "document_guid",
    include_text_sample: bool = False,
) -> list[tuple]:
    """Return one plain tuple per entity. No DataFrame is built here.

    Use this directly (or via `rows_to_dataframe`) when processing many
    documents so you only construct ONE DataFrame at the very end.
    """
    entities = json_data.get("entities") or {}
    if not entities:
        return []

    # Hoisted out of the loop: these are identical for every entity in the doc.
    raw_text = doc[text_column]
    text = str(raw_text) if pd.notna(raw_text) else ""
    doc_len = len(text)
    updatetime = doc[time_column]
    guid = doc[guid_column]

    rows: list[tuple] = []
    append = rows.append
    first = True

    for ent in entities.values():
        start = ent.get("start", 0)
        end = ent.get("end", 0)

        if include_text_sample:
            sample = text[max(0, start - window) : min(doc_len, end + window)]
        else:
            sample = NAN

        full = text if full_doc and first else NAN
        first = False

        append(
            (
                current_pat_client_id_code,
                updatetime,
                ent.get("pretty_name"),
                ent.get("cui"),
                ent.get("type_ids", []),
                ent.get("types", []),
                ent.get("source_value"),
                ent.get("detected_name"),
                ent.get("acc", 1.0),
                ent.get("context_similarity", 1.0),
                start,
                end,
                ent.get("icd10", []),
                ent.get("ontologies", []),
                ent.get("snomed", []),
                ent.get("id"),
                *_meta_tuple(ent.get("meta_anns") or {}),
                sample,
                full,
                guid,
            ),
        )
    return rows


def rows_to_dataframe(
    rows: Iterable[tuple],
    time_column: str = "updatetime",
    guid_column: str = "document_guid",
) -> pd.DataFrame:
    """Build the DataFrame once from tuples (empty frame if no rows)."""
    return pd.DataFrame.from_records(
        list(rows),
        columns=_columns(time_column, guid_column),
    )


def _synthetic_rows(
    doc: pd.Series,
    pat_id: str,
    text_column: str,
    time_column: str,
    guid_column: str,
) -> list[tuple]:
    return [
        (
            pat_id,
            doc[time_column] if time_column in doc.index else None,
            "Synthetic Entity",
            "TEST_SYNT_001",
            ["T99"],
            ["synthetic"],
            "synthetic_entity",
            "synthetic_entity",
            0.85,
            0.85,
            0,
            len(str(doc.get(text_column, ""))),
            [],
            [],
            [],
            "test_synthetic_0",
            "Recent",
            0.9,
            "True",
            0.95,
            "Patient",
            0.98,
            NAN,
            NAN,
            doc[guid_column] if guid_column in doc.index else None,
        ),
    ]


def json_to_dataframe(
    json_data: dict[str, Any],
    doc: pd.Series,
    current_pat_client_id_code: str,
    full_doc: bool = False,
    window: int = 300,
    text_column: str = "body_analysed",
    time_column: str = "updatetime",
    guid_column: str = "document_guid",
    include_text_sample: bool = False,
    testing: bool = False,
) -> pd.DataFrame:
    """Drop-in replacement: one row per MedCAT entity, built with one DataFrame."""
    try:
        rows = json_to_rows(
            json_data,
            doc,
            current_pat_client_id_code,
            full_doc,
            window,
            text_column,
            time_column,
            guid_column,
            include_text_sample,
        )
    except Exception:
        logger.exception(
            "json_to_rows failed (type=%s, len=%s)",
            type(json_data),
            len(json_data),
        )
        raise

    if not rows and testing:
        rows = _synthetic_rows(
            doc,
            current_pat_client_id_code,
            text_column,
            time_column,
            guid_column,
        )
    return rows_to_dataframe(rows, time_column, guid_column)


def docs_to_dataframe(
    items: Iterable[tuple[dict[str, Any], pd.Series, str]],
    **kwargs: Any,
) -> pd.DataFrame:
    """Batch helper: (json_data, doc, patient_id) triples -> ONE DataFrame.

    Much faster than calling json_to_dataframe per document and concatenating.
    kwargs: full_doc, window, text_column, time_column, guid_column,
    include_text_sample.
    """
    all_rows: list[tuple] = []
    for json_data, doc, pat_id in items:
        all_rows.extend(json_to_rows(json_data, doc, pat_id, **kwargs))
    return rows_to_dataframe(
        all_rows,
        kwargs.get("time_column", "updatetime"),
        kwargs.get("guid_column", "document_guid"),
    )
