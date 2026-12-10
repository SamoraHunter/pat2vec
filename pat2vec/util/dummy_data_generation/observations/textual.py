"""Textual observation generators for MRC clinical notes and Reports."""

import random

import pandas as pd

from pat2vec.util.dummy_data_generation.generator_helpers import (
    create_random_date_from_globals,
    get_uk_faker,
)
from pat2vec.util.dummy_data_generation.sequence_generators import (
    generate_patient_timeline,
    get_patient_timeline_dummy,
)

random_state = 42
faker = get_uk_faker()
faker.seed_instance(random_state)
random.seed(random_state)


def generate_observations_MRC_text_data(
    num_rows: int,
    entered_list: list[str],
    global_start_year: int,
    global_start_month: int,
    global_end_year: int,
    global_end_month: int,
    global_start_day: int = 1,
    global_end_day: int = 31,
    use_GPT: bool = False,
    fields_list: list[str] | None = None,
) -> pd.DataFrame:
    """Generates dummy data for the 'observations' index (MRC clinical notes)."""
    if fields_list is None:
        fields_list = [
            "observation_guid",
            "client_idcode",
            "obscatalogmasteritem_displayname",
            "observation_valuetext_analysed",
            "observationdocument_recordeddtm",
            "clientvisit_visitidcode",
            "_id",
            "_index",
            "_score",
        ]
    df_holder_list = []

    for i in range(len(entered_list)):
        current_pat_client_id_code = entered_list[i]

        timeline_generator = (
            generate_patient_timeline if use_GPT else get_patient_timeline_dummy
        )

        data = {
            "observation_guid": [faker.uuid4() for _ in range(num_rows)],
            "client_idcode": [current_pat_client_id_code for _ in range(num_rows)],
            "obscatalogmasteritem_displayname": [
                "AoMRC_ClinicalSummary_FT" for _ in range(num_rows)
            ],
            "observation_valuetext_analysed": [
                (
                    timeline_generator(current_pat_client_id_code)
                    if use_GPT
                    else get_patient_timeline_dummy(current_pat_client_id_code) or ""
                )
                for _ in range(num_rows)
            ],
            "observationdocument_recordeddtm": [
                create_random_date_from_globals(
                    global_start_year,
                    global_start_month,
                    global_end_year,
                    global_end_month,
                    global_start_day,
                    global_end_day,
                ).strftime("%Y-%m-%dT%H:%M:%S")
                for _ in range(num_rows)
            ],
            "clientvisit_visitidcode": [f"visit_{i}" for i in range(num_rows)],
        }

        df = pd.DataFrame(data)
        df_holder_list.append(df)

    if not df_holder_list:
        return pd.DataFrame(columns=fields_list)

    df = pd.concat(df_holder_list, ignore_index=True)

    target_col = "observation_valuetext_analysed"
    if target_col in df.columns and target_col not in fields_list:
        fields_list.append(target_col)

    for field in fields_list:
        if field not in df.columns:
            df[field] = None

    df = df[fields_list]

    # Replace any np.nan values with None to ensure proper JSON serialization
    # This prevents Elasticsearch indexing errors from NaN tokens
    df = df.where(pd.notnull(df), None)

    return df.reset_index(drop=True)


def generate_observations_Reports_text_data(
    num_rows: int,
    entered_list: list[str],
    global_start_year: int,
    global_start_month: int,
    global_end_year: int,
    global_end_month: int,
    global_start_day: int = 1,
    global_end_day: int = 31,
    use_GPT: bool = False,
    fields_list: list[str] | None = None,
) -> pd.DataFrame:
    """Generates dummy data for the 'basic_observations' index (Reports)."""
    if fields_list is None:
        fields_list = [
            "basicobs_guid",
            "client_idcode",
            "basicobs_itemname_analysed",
            "basicobs_value_analysed",
            "textualObs",
            "updatetime",
            "clientvisit_visitidcode",
            "_id",
            "_index",
            "_score",
        ]
    random.seed(random_state)
    df_holder_list = []

    timeline_generator = (
        generate_patient_timeline if use_GPT else get_patient_timeline_dummy
    )

    for i in range(len(entered_list)):
        current_pat_client_id_code = entered_list[i]

        data = {
            "basicobs_guid": [faker.uuid4() for _ in range(num_rows)],
            "client_idcode": [current_pat_client_id_code for _ in range(num_rows)],
            "basicobs_itemname_analysed": ["Report" for _ in range(num_rows)],
            "basicobs_value_analysed": [""] * num_rows,
            "textualObs": [
                (
                    timeline_generator(current_pat_client_id_code)
                    if use_GPT
                    else get_patient_timeline_dummy(current_pat_client_id_code) or ""
                )
                for _ in range(num_rows)
            ],
            "updatetime": [
                create_random_date_from_globals(
                    global_start_year,
                    global_start_month,
                    global_end_year,
                    global_end_month,
                    global_start_day,
                    global_end_day,
                ).strftime("%Y-%m-%dT%H:%M:%S")
                for _ in range(num_rows)
            ],
            "clientvisit_visitidcode": [f"visit_{i}" for i in range(num_rows)],
        }

        df = pd.DataFrame(data)
        df_holder_list.append(df)

    if not df_holder_list:
        return pd.DataFrame(columns=fields_list)

    df = pd.concat(df_holder_list, ignore_index=True)

    target_col = "textualObs"
    if target_col in df.columns and target_col not in fields_list:
        fields_list.append(target_col)

    for field in fields_list:
        if field not in df.columns:
            df[field] = None

    df = df[fields_list]

    # Replace any np.nan values with None to ensure proper JSON serialization
    # This prevents Elasticsearch indexing errors from NaN tokens
    df = df.where(pd.notnull(df), None)

    return df.reset_index(drop=True)
