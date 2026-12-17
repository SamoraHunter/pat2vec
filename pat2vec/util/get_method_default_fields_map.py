"""Provides a mapping from pat2vec's `get` methods to the default fields
they query. This helps users understand the data sources for each
feature extraction function.
"""

from pat2vec.pat2vec_get_methods.get_method_appointments import APPOINTMENT_FIELDS
from pat2vec.pat2vec_get_methods.get_method_ascribe_translog import (
    ASCRIBE_TRANSGLOG_FIELDS,
)
from pat2vec.pat2vec_get_methods.get_method_bed import BED_FIELDS
from pat2vec.pat2vec_get_methods.get_method_bloods import BLOODS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_bmi import BMI_FIELDS
from pat2vec.pat2vec_get_methods.get_method_core02 import CORE_O2_FIELDS
from pat2vec.pat2vec_get_methods.get_method_core_resus import CORE_RESUS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_demo import DEMOGRAPHICS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_deprivation_index import DEPRIVATION_FIELDS
from pat2vec.pat2vec_get_methods.get_method_diagnostics import DIAGNOSTICS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_drugs import DRUG_FIELDS

# epic_orders, epic_medical_history are now only available via annotations
# from pat2vec.pat2vec_get_methods.get_method_epic_orders import EPIC_ORDERS_FIELDS
# from pat2vec.pat2vec_get_methods.get_method_epic_medical_history import (
#     EPIC_MEDICAL_HISTORY_FIELDS,
# )
# from pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes import (
#     EPIC_CLINICAL_NOTES_FIELDS,
# )
from pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_appointments import (
    EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS,
)
from pat2vec.pat2vec_get_methods.get_method_epic_encounters import EPIC_ENCOUNTER_FIELDS
from pat2vec.pat2vec_get_methods.get_method_epic_lab_results import (
    EPIC_LAB_RESULTS_FIELDS,
)

# epic_imaging_reports, epic_orders, epic_medical_history are now only available via annotations
# from pat2vec.pat2vec_get_methods.get_method_epic_imaging_reports import (
#     EPIC_IMAGING_REPORTS_FIELDS,
# )
from pat2vec.pat2vec_get_methods.get_method_epic_patients import EPIC_PATIENTS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_hosp_site import HOSP_SITE_FIELDS
from pat2vec.pat2vec_get_methods.get_method_obs import OBS_FIELDS
from pat2vec.pat2vec_get_methods.get_method_smoking import SMOKING_FIELDS
from pat2vec.pat2vec_get_methods.get_method_vte_status import VTE_FIELDS
from pat2vec.util.post_processing_annotations import EMPTY_ANNOT_COLS

# This dictionary maps the name of the 'get' function to the default
# list of fields it queries.
GET_METHOD_DEFAULT_FIELDS_MAP: dict[str, list[str]] = {
    "get_appointments": APPOINTMENT_FIELDS,
    "get_appointments_features": APPOINTMENT_FIELDS,
    "get_ascribe_translog": ASCRIBE_TRANSGLOG_FIELDS,
    "get_bed": BED_FIELDS,
    "get_bed_features": BED_FIELDS,
    "get_current_pat_bloods": BLOODS_FIELDS,
    "get_bmi_features": BMI_FIELDS,
    "get_core_02": CORE_O2_FIELDS,
    "get_core_resus": CORE_RESUS_FIELDS,
    "get_demographics3": DEMOGRAPHICS_FIELDS,
    "get_demo": DEMOGRAPHICS_FIELDS,
    "get_demographics_data": DEMOGRAPHICS_FIELDS,
    "get_current_pat_diagnostics": DIAGNOSTICS_FIELDS,
    "get_current_pat_drugs": DRUG_FIELDS,
    "get_drug_features": DRUG_FIELDS,
    "get_deprivation_index": DEPRIVATION_FIELDS,
    "get_deprivation_features": DEPRIVATION_FIELDS,
    "get_hosp_site": HOSP_SITE_FIELDS,
    "get_smoking": SMOKING_FIELDS,
    "get_current_pat_smoking": SMOKING_FIELDS,
    "get_epic_encounters": EPIC_ENCOUNTER_FIELDS,
    # epic_imaging_reports, epic_orders, epic_medical_history are now only available via annotations
    # "get_epic_imaging_reports": EPIC_IMAGING_REPORTS_FIELDS,
    "get_news": [],  # NEWS_FIELDS is not defined, use empty list for now
    "get_news_features": [],
    "get_obs_features": OBS_FIELDS,
    "get_current_pat_obs": OBS_FIELDS,
    "get_current_pat_height": BMI_FIELDS,
    "get_height_features": BMI_FIELDS,
    "get_weight_features": BMI_FIELDS,
    "get_current_pat_weight": BMI_FIELDS,
    "get_current_pat_problem_list": [],
    "get_current_pat_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_annotations_mrc_cs": EMPTY_ANNOT_COLS,
    "get_current_pat_annotations_features": EMPTY_ANNOT_COLS,
    "get_current_pat_textual_obs_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_epic_orders_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_epic_clinical_notes_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_epic_clinical_notes_appointments_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_epic_imaging_reports_annotations": EMPTY_ANNOT_COLS,
    "get_current_pat_epic_medical_history_annotations": EMPTY_ANNOT_COLS,
    # Deprecated aliases kept for backward compatibility with old config keys
    "get_epic_clinical_notes_annotations": EMPTY_ANNOT_COLS,
    "get_epic_clinical_notes_appointments_annotations": EMPTY_ANNOT_COLS,
    "get_epic_imaging_reports_annotations": EMPTY_ANNOT_COLS,
    "get_epic_medical_history_annotations": EMPTY_ANNOT_COLS,
    "get_epic_patients": EPIC_PATIENTS_FIELDS,
    "get_epic_lab_results": EPIC_LAB_RESULTS_FIELDS,
    # "get_epic_orders": EPIC_ORDERS_FIELDS,
    # "get_epic_medical_history": EPIC_MEDICAL_HISTORY_FIELDS,
    # "get_epic_clinical_notes": EPIC_CLINICAL_NOTES_FIELDS,
    "get_epic_clinical_notes_appointments": EPIC_CLINICAL_NOTES_APPOINTMENTS_FIELDS,
    "get_vte_status": VTE_FIELDS,
    "get_vte_status_features": VTE_FIELDS,
    "get_current_pat_report_annotations": EMPTY_ANNOT_COLS,
    "get_covid": [],
}


def get_default_fields_for_method(method_name: str) -> list[str] | None:
    """Retrieves the default list of fields for a given `get` method.

    Args:
    ----
        method_name: The name of the `get` method (e.g., 'get_current_pat_bloods').

    Returns:
    -------
        A list of default fields, or None if the method is not found.

    """
    return GET_METHOD_DEFAULT_FIELDS_MAP.get(method_name)


def get_all_method_default_fields() -> dict[str, list[str]]:
    """Retrieves a dictionary of all `get` methods and their default fields.

    Returns
    -------
        A dictionary mapping method names to their default list of fields.

    """
    return GET_METHOD_DEFAULT_FIELDS_MAP.copy()
