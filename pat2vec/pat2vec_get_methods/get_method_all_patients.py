"""Search for data across ALL patients in Elasticsearch without patient list.

This module provides methods to extend the main pat2vec class with search
capabilities that return records from ALL patients, not just a specified cohort.
Useful for discovering patients based on specific conditions (e.g., potassium >= 6.0).
"""

import logging

logger = logging.getLogger(__name__)

import pandas as pd

from pat2vec.util.elasticsearch_index_config import (
    BLOODS_FIELDS,
    DRUG_FIELDS,
)
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name


def add_all_patients_methods_to_main(main_class):
    """Add search_all_patients methods to the main pat2vec class.

    Args:
        main_class: The pat2vec main class to extend

    """

    def search_all_patients_bloods(
        self,
        fields: list[str] | None = None,
    ) -> pd.DataFrame:
        """Get blood test results from ALL patients.

        Args:
            fields: Optional list of field names to return. If None, uses
                BLOODS_FIELDS with default columns (client_idcode,
                basicobs_itemname_analysed, basicobs_value_numeric, basicobs_entered).

        Returns:
            pd.DataFrame: All blood test records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_basic_observations_data,
            )

            df = pd.DataFrame(generate_basic_observations_data(5))
            if fields:
                return df[[c for c in fields if c in df.columns]]
            return df[BLOODS_FIELDS]

        query: dict[str, object] = {
            "query": {"match_all": {}},
            "_source": fields or BLOODS_FIELDS,
        }

        try:
            return self.cs.cogstack2df(
                query=query,
                index=resolve_index_name(
                    "get_current_pat_bloods",
                    fallback="basic_observations",
                ),
                column_headers=None,
            )

        except Exception as e:
            logger.error(f"Error searching bloods data: {e}")
            return pd.DataFrame()

    def search_all_patients_bloods_filtered(
        self,
        item_name: str | None = None,
        value_min: float | None = None,
        value_max: float | None = None,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get blood test results with optional filters.

        Args:
            item_name: Blood test name to search for (e.g., "Potassium")
            value_min: Minimum numeric value filter (inclusive)
            value_max: Maximum numeric value filter (inclusive)
            additional_search_string: Additional Elasticsearch query string

        Returns:
            pd.DataFrame: Matching blood test records from ALL patients

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_basic_observations_data,
            )

            df = pd.DataFrame(generate_basic_observations_data(5))
            if item_name:
                df = df[
                    df["basicobs_itemname_analysed"].str.contains(
                        item_name,
                        case=False,
                        na=False,
                    )
                ]
            if value_min is not None or value_max is not None:
                range_conditions = []
                if value_min is not None:
                    range_conditions.append(df["basicobs_value_numeric"] >= value_min)
                if value_max is not None:
                    range_conditions.append(df["basicobs_value_numeric"] <= value_max)
                if range_conditions:
                    mask = range_conditions[0]
                    for cond in range_conditions[1:]:
                        mask = mask & cond
                    df = df[mask].copy()
            return df[BLOODS_FIELDS]

        must_clauses: list[dict] = []

        if item_name:
            must_clauses.append({"match": {"basicobs_itemname_analysed": item_name}})

        range_clause: dict[str, object] = {}
        if value_min is not None:
            range_clause["gte"] = value_min
        if value_max is not None:
            range_clause["lte"] = value_max

        if range_clause:
            must_clauses.append({"range": {"basicobs_value_numeric": range_clause}})

        if additional_search_string:
            must_clauses.append(
                {
                    "query_string": {
                        "query": additional_search_string,
                        "default_operator": "AND",
                    },
                },
            )

        query: dict[str, object] = {
            "query": (
                {"bool": {"must": must_clauses}} if must_clauses else {"match_all": {}}
            ),
            "_source": [
                "client_idcode",
                "basicobs_itemname_analysed",
                "basicobs_value_numeric",
                "basicobs_entered",
            ],
        }

        try:
            return self.cs.cogstack2df(
                query=query,
                index=resolve_index_name(
                    "get_current_pat_bloods",
                    fallback="basic_observations",
                ),
                column_headers=None,
            )

        except Exception as e:
            logger.error(f"Error searching bloods data: {e}")
            return pd.DataFrame()

    def search_all_patients_drugs(
        self,
        fields: list[str] | None = None,
    ) -> pd.DataFrame:
        """Get all drug records from ALL patients.

        Args:
            fields: Optional list of field names to return. If None, uses
                DRUG_FIELDS with default columns (client_idcode, order_name,
                order_createdwhen).

        Returns:
            pd.DataFrame: All drug records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_drug_orders_data,
            )

            df = pd.DataFrame(generate_drug_orders_data(5))
            if fields:
                return df[[c for c in fields if c in df.columns]]
            return df[DRUG_FIELDS]

        query: dict[str, object] = {
            "query": {"match_all": {}},
            "_source": fields or DRUG_FIELDS,
        }

        try:
            return self.cs.cogstack2df(
                query=query,
                index=resolve_index_name("get_current_pat_drugs", fallback="order"),
                column_headers=None,
            )

        except Exception as e:
            logger.error(f"Error searching drug data: {e}")
            return pd.DataFrame()

    def search_all_patients_drugs_filtered(
        self,
        drug_name: str | None = None,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get drug records with optional filters.

        Args:
            drug_name: Drug name to search for
            additional_search_string: Additional Elasticsearch query string

        Returns:
            pd.DataFrame: Matching drug records from ALL patients

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_drug_orders_data,
            )

            df = pd.DataFrame(generate_drug_orders_data(5))
            if drug_name:
                df = df[df["order_name"].str.contains(drug_name, case=False, na=False)]
            return df[DRUG_FIELDS]

        must_clauses: list[dict] = []

        if drug_name:
            must_clauses.append({"match": {"order_name": drug_name}})

        if additional_search_string:
            must_clauses.append(
                {
                    "query_string": {
                        "query": additional_search_string,
                        "default_operator": "AND",
                    },
                },
            )

        query: dict[str, object] = {
            "query": (
                {"bool": {"must": must_clauses}} if must_clauses else {"match_all": {}}
            ),
            "_source": ["client_idcode", "order_name", "order_createdwhen"],
        }

        try:
            return self.cs.cogstack2df(
                query=query,
                index=resolve_index_name(
                    "get_current_pat_drugs",
                    fallback="order",
                ),
                column_headers=None,
            )

        except Exception as e:
            logger.error(f"Error searching drug data: {e}")
            return pd.DataFrame()

    def search_all_patients_generic(
        self,
        index_name: str,
        additional_search_string: str | None = None,
        fields: list[str] | None = None,
    ) -> pd.DataFrame:
        """Generic search for any Elasticsearch index across ALL patients.

        Args:
            index_name: Elasticsearch index to query (e.g., 'basic_observations', 'order')
            additional_search_string: Optional Elasticsearch query string
            fields: Optional list of field names to return. If None, returns all
                source fields.

        Returns:
            pd.DataFrame: Matching records from ALL patients

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            logger.info(f"Testing mode: returning dummy data for index '{index_name}'")
            return pd.DataFrame()

        query = {"query": {"match_all": {}}}
        if additional_search_string:
            query["query"] = {
                "query_string": {
                    "query": additional_search_string,
                    "default_operator": "AND",
                },
            }

        if fields:
            query["_source"] = fields

        try:
            return self.cs.cogstack2df(
                query=query,
                index=index_name,
                column_headers=None,
            )

        except Exception as e:
            logger.error(f"Error searching generic data: {e}")
            return pd.DataFrame()

    def search_all_patients_appointments(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get appointment records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Appointment records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_appointments_data,
            )

            return pd.DataFrame(generate_appointments_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_appointments",
                fallback="pims_apps*",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_bmi(
        self,
        fields: list[str] | None = None,
    ) -> pd.DataFrame:
        """Get BMI observations from ALL patients.

        Args:
            fields: Optional list of field names to return. If None, uses
                BMI_FIELDS with default columns (observation_guid, client_idcode,
                obscatalogmasteritem_displayname, observation_valuetext_analysed,
                observationdocument_recordeddtm, clientvisit_visitidcode).

        Returns:
            pd.DataFrame: BMI records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_bmi_data,
            )

            df = pd.DataFrame(generate_bmi_data(5))
            if fields:
                return df[[c for c in fields if c in df.columns]]
            return df

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_bmi_features",
                fallback="observations",
            ),
            fields=fields,
        )

    def search_all_patients_demographics(
        self,
        fields: list[str] | None = None,
    ) -> pd.DataFrame:
        """Get demographic records from ALL patients.

        Args:
            fields: Optional list of field names to return. If None, uses
                DEMOGRAPHICS_FIELDS with default columns (client_idcode,
                client_firstname, client_lastname, client_gendercode).

        Returns:
            pd.DataFrame: Demographic records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epr_documents_personal_data,
            )

            df = pd.DataFrame(generate_epr_documents_personal_data(5))
            if fields:
                return df[[c for c in fields if c in df.columns]]
            return df

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_demo",
                fallback="epr_documents",
            ),
            fields=fields,
        )

    def search_all_patients_diagnostic_orders(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get diagnostic order records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Diagnostic order records

        """
        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_current_pat_diagnostics",
                fallback="order",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_epic_encounters(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get Epic encounter records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Epic encounter records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epic_encounters_data,
            )

            return pd.DataFrame(generate_epic_encounters_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_epic_encounters",
                fallback="epic_encounters",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_epic_lab_results(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get Epic lab result records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Epic lab result records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epic_lab_results_data,
            )

            return pd.DataFrame(generate_epic_lab_results_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_epic_lab_results",
                fallback="epic_lab_results",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_notes_clinical(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get clinical notes from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Clinical note records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epic_clinical_notes_data,
            )

            return pd.DataFrame(generate_epic_clinical_notes_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_epic_clinical_notes",
                fallback="epic_clinical_notes",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_medical_history(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get medical history records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Medical history records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epic_medical_history_data,
            )

            return pd.DataFrame(generate_epic_medical_history_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_epic_medical_history",
                fallback="epic_medical_history",
            ),
            additional_search_string=additional_search_string,
        )

    def search_all_patients_imaging_reports(
        self,
        additional_search_string: str | None = None,
    ) -> pd.DataFrame:
        """Get imaging report records from ALL patients.

        Args:
            additional_search_string: Optional Elasticsearch query string

        Returns:
            pd.DataFrame: Imaging report records

        """
        if self.config_obj.testing and not getattr(
            self.config_obj,
            "testing_elastic",
            False,
        ):
            from pat2vec.util.get_dummy_data_cohort_searcher import (
                generate_epic_imaging_reports_data,
            )

            return pd.DataFrame(generate_epic_imaging_reports_data(5))

        return self.search_all_patients_generic(
            index_name=resolve_index_name(
                "get_epic_imaging_reports",
                fallback="epic_imaging_reports",
            ),
            additional_search_string=additional_search_string,
        )

    # Add all methods to the main class
    main_class.search_all_patients_bloods = search_all_patients_bloods
    main_class.search_all_patients_bloods_filtered = search_all_patients_bloods_filtered
    main_class.search_all_patients_drugs = search_all_patients_drugs
    main_class.search_all_patients_drugs_filtered = search_all_patients_drugs_filtered
    main_class.search_all_patients_generic = search_all_patients_generic
    main_class.search_all_patients_appointments = search_all_patients_appointments
    main_class.search_all_patients_bmi = search_all_patients_bmi
    main_class.search_all_patients_demographics = search_all_patients_demographics
    main_class.search_all_patients_diagnostic_orders = (
        search_all_patients_diagnostic_orders
    )
    main_class.search_all_patients_epic_encounters = search_all_patients_epic_encounters
    main_class.search_all_patients_epic_lab_results = (
        search_all_patients_epic_lab_results
    )
    main_class.search_all_patients_notes_clinical = search_all_patients_notes_clinical
    main_class.search_all_patients_medical_history = search_all_patients_medical_history
    main_class.search_all_patients_imaging_reports = search_all_patients_imaging_reports

    return main_class
