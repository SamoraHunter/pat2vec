"""Configuration mapping for search method parameters.

This module provides a centralized configuration for all get_method_*.py files,
defining default values for time fields, index names, client ID term names,
and optional search terms. This eliminates DRY violations across 40+ files.
"""

from typing import TypedDict


class SearchMethodConfig(TypedDict):
    """Configuration for a single search method."""

    time_field_name: str
    time_field_default: str | int
    index_name: str
    client_idcode_term_name: str | None
    searchable_term: str | None


SEARCH_METHOD_CONFIGS: dict[str, SearchMethodConfig] = {
    "appointments": {
        "time_field_name": "appointmentdatetime",
        "time_field_default": "AppointmentDateTime",
        "index_name": "pims_apps*",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "deprivation_index": {
        "time_field_name": "appointmentdatetime",
        "time_field_default": "AppointmentDateTime",
        "index_name": None,
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "ascribe_translog": {
        "time_field_name": "logdatetime",
        "time_field_default": "logdatetime",
        "index_name": "ascribe_translog",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "bed": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": "client_idcode.keyword",
        "searchable_term": "CORE_BedNumber3",
    },
    "bloods": {
        "time_field_name": "basicobs_entered",
        "time_field_default": "basicobs_entered",
        "index_name": "basic_observations",
        "client_idcode_term_name": "client_idcode",
        "searchable_term": None,
    },
    "bmi": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "core02": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": "CORE_SpO2",
    },
    "core_resus": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "covid": {
        "time_field_name": "basicobs_entered",
        "time_field_default": "basicobs_entered",
        "index_name": "basic_observations",
        "client_idcode_term_name": "client_idcode.keyword",
        "searchable_term": None,
    },
    "demographics": {
        "time_field_name": "updatetime",
        "time_field_default": "updatetime",
        "index_name": "epr_documents",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "diagnostics": {
        "time_field_name": "order_createdwhen",
        "time_field_default": "order_createdwhen",
        "index_name": "order",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "drugs": {
        "time_field_name": "order_createdwhen",
        "time_field_default": "order_createdwhen",
        "index_name": "order",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_clinical_notes": {
        "time_field_name": "document_CreatedWhen",
        "time_field_default": "document_CreatedWhen",
        "index_name": "epic_clinical_notes",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_clinical_notes_appointments": {
        "time_field_name": "document_UpdatedWhen",
        "time_field_default": "document_UpdatedWhen",
        "index_name": "epic_clinical_notes_appointments",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_encounters": {
        "time_field_name": "activity_AdmissionDate",
        "time_field_default": "activity_AdmissionDate",
        "index_name": "epic_encounters",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_imaging_reports": {
        "time_field_name": "document_CreatedWhen",
        "time_field_default": "document_CreatedWhen",
        "index_name": "epic_imaging_reports",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_lab_results": {
        "time_field_name": "document_CollectedDate",
        "time_field_default": "document_CollectedDate",
        "index_name": "epic_lab_results",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_medical_history": {
        "time_field_name": "document_CreatedWhen",
        "time_field_default": "document_CreatedWhen",
        "index_name": "epic_medical_history",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_orders": {
        "time_field_name": "document_UpdatedWhen",
        "time_field_default": "document_UpdatedWhen",
        "index_name": "epic_orders",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "epic_patients": {
        "time_field_name": "patient_BirthDate",
        "time_field_default": "patient_BirthDate",
        "index_name": "epic_patients",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "height": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "hosp_site": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": "client_idcode.keyword",
        "searchable_term": None,
    },
    "news": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "smoking": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": "client_idcode.keyword",
        "searchable_term": "CORE_SmokingStatus",
    },
    "vte_status": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
    "weight": {
        "time_field_name": "observationdocument_recordeddtm",
        "time_field_default": "observationdocument_recordeddtm",
        "index_name": "observations",
        "client_idcode_term_name": None,
        "searchable_term": None,
    },
}


def get_method_config(method_name: str) -> SearchMethodConfig | None:
    """Retrieves the configuration for a given search method.

    Args:
        method_name: The name of the search method (e.g., 'smoking', 'bloods').

    Returns:
        A SearchMethodConfig dictionary, or None if not found.

    """
    return SEARCH_METHOD_CONFIGS.get(method_name)


#: Maps short search-method names (SEARCH_METHOD_CONFIGS keys) to the
#: canonical index-mapping keys in elasticsearch_index_mapping.DEFAULT_INDEX_MAP,
#: so index names resolved through this config honour user overrides.
SHORT_NAME_INDEX_KEY_MAP: dict[str, str] = {
    "appointments": "get_appointments",
    "deprivation_index": "get_deprivation_index",
    "ascribe_translog": "get_ascribe_translog",
    "bed": "get_bed",
    "bloods": "get_current_pat_bloods",
    "bmi": "get_bmi_features",
    "core02": "get_core_02",
    "core_resus": "get_core_resus",
    "covid": "get_covid",
    "demographics": "get_demo",
    "diagnostics": "get_current_pat_diagnostics",
    "drugs": "get_current_pat_drugs",
    "epic_clinical_notes": "get_epic_clinical_notes",
    "epic_clinical_notes_appointments": "get_epic_clinical_notes_appointments",
    "epic_encounters": "get_epic_encounters",
    "epic_imaging_reports": "get_epic_imaging_reports",
    "epic_lab_results": "get_epic_lab_results",
    "epic_medical_history": "get_epic_medical_history",
    "epic_orders": "get_epic_orders",
    "epic_patients": "get_epic_patients",
    "height": "get_current_pat_height",
    "hosp_site": "get_hosp_site",
    "news": "get_news",
    "smoking": "get_smoking",
    "vte_status": "get_vte_status",
    "weight": "get_current_pat_weight",
}


def resolve_index_key_for_short_name(method_name: str) -> str:
    """Return the canonical index-mapping key for a short search-method name.

    Unknown names are returned unchanged so callers can fall back to their
    own defaults.
    """
    return SHORT_NAME_INDEX_KEY_MAP.get(method_name, method_name)


def get_all_method_configs() -> dict[str, SearchMethodConfig]:
    """Retrieves all method configurations.

    Returns:
        A copy of the configuration dictionary.

    """
    return SEARCH_METHOD_CONFIGS.copy()
