import logging
import os
from typing import Any

_logger = logging.getLogger(__name__)


import pandas as pd
from sqlalchemy import inspect, text

from pat2vec.util.elasticsearch_index_config import APPOINTMENT_FIELDS
from pat2vec.util.elasticsearch_index_mapping import resolve_index_name
from pat2vec.util.helper_functions import get_df_from_db
from pat2vec.util.methods_get import exist_check


def get_pat_batch_appointments(
    current_pat_client_id_code: str,
    search_term: str,
    config_obj: Any,
    cohort_searcher_with_terms_and_search: Any,
) -> pd.DataFrame:
    """Retrieves a batch of appointments for a patient.

    Args:
    ----
        current_pat_client_id_code: The patient's unique identifier.
        search_term: The term to search for (currently unused).
        config_obj: The main configuration object.
        cohort_searcher_with_terms_and_search: The search function to use.

    Returns:
    -------
        A DataFrame containing the batch of appointments.

    """
    if config_obj is None or not all(
        hasattr(config_obj, attr)
        for attr in [
            "global_start_year",
            "global_start_month",
            "global_end_year",
            "global_end_month",
        ]
    ):
        msg = "Invalid or missing configuration object."
        raise ValueError(msg)

    global_start_year = config_obj.global_start_year
    global_start_month = config_obj.global_start_month
    global_end_year = config_obj.global_end_year
    global_end_month = config_obj.global_end_month
    global_start_day = config_obj.global_start_day
    global_end_day = config_obj.global_end_day

    appointments_time_field = config_obj.appointments_time_field

    batch_target = pd.DataFrame()

    if config_obj.storage_backend == "database":
        try:
            table_name = "raw_appointments"
            schema_name = "raw_data"

            if not config_obj.overwrite_stored_pat_observations:
                df = get_df_from_db(
                    config_obj,
                    schema_name,
                    table_name,
                    patient_ids=[current_pat_client_id_code],
                    patient_id_column="HospitalID",
                    warn_on_missing=False,
                )
                if not df.empty:
                    return df
        except Exception as e:
            _logger.error(
                f"Error with database backend for appointments for patient {current_pat_client_id_code}: {e}",
            )
            msg = f"Failed to get appointments batch for patient {current_pat_client_id_code}"
            raise RuntimeError(msg)

    appointments_target_path = os.path.join(
        config_obj.pre_appointments_batch_path,
        str(current_pat_client_id_code) + ".csv",
    )
    existence_check = exist_check(appointments_target_path, config_obj)

    should_fetch = False
    if config_obj.storage_backend == "database" or (
        (config_obj.store_pat_batch_observations and not existence_check)
        or existence_check is False
    ):
        should_fetch = True

    try:
        if should_fetch:
            batch_target = cohort_searcher_with_terms_and_search(
                index_name=resolve_index_name(
                    "get_appointments",
                    fallback="pims_apps*",
                ),
                fields_list=[
                    "Popular",
                    "AppointmentType",
                    "AttendanceReference",
                    "ClinicCode",
                    "ClinicDesc",
                    "Consultant",
                    "DateModified",
                    "DNA",
                    "HospitalID",
                    "PatNHSNo",
                    "Specialty",
                    "AppointmentDateTime",
                    "Attended",
                    "CancDesc",
                    "CancRefNo",
                    "ConsultantCode",
                    "DateCreated",
                    "Ethnicity",
                    "Gender",
                    "NHSNoStatusCode",
                    "NotSpec",
                    "PatDateOfBirth",
                    "PatForename",
                    "PatPostCode",
                    "PatSurname",
                    "PiMsPatRefNo",
                    "Primarykeyfieldname",
                    "Primarykeyfieldvalue",
                    "SessionCode",
                    "SpecialtyCode",
                ],
                term_name="HospitalID",
                entered_list=[current_pat_client_id_code],
                search_string=f"{appointments_time_field}:[{global_start_year}-{global_start_month}-{global_start_day} TO {global_end_year}-{global_end_month}-{global_end_day}]",
            )

            _logger.debug(
                f"ES returned {len(batch_target)} rows for patient {current_pat_client_id_code}",
            )

            if len(batch_target) > 0:
                _logger.info(
                    f"DEBUG ES batch sample: HospitalID={batch_target.iloc[0].get('HospitalID', 'N/A')}, AppointmentDateTime={batch_target.iloc[0].get('AppointmentDateTime', 'N/A')}",
                )

            if (
                config_obj.store_pat_batch_observations
                or config_obj.overwrite_stored_pat_observations
            ):
                should_save = False

                if config_obj.storage_backend == "database":
                    if not batch_target.empty:
                        should_save = True

                    elif getattr(config_obj, "testing", False):
                        should_save = True

                        dummy_data = {
                            "client_idcode": [current_pat_client_id_code],
                        }
                        for field in APPOINTMENT_FIELDS:
                            if field != "client_idcode":
                                dummy_data[field] = [None]
                        batch_target = pd.DataFrame(dummy_data)

                if should_save:
                    # Drop Elasticsearch metadata columns before saving to database

                    cols_to_drop = ["_id", "_index", "_score"]

                    for col in cols_to_drop:
                        if col in batch_target.columns:
                            batch_target = batch_target.drop(columns=col)

                    try:
                        engine = config_obj.db_engine
                        if engine:
                            with engine.begin() as connection:
                                table_name = "raw_appointments"
                                schema_name = "raw_data"
                                db_table = (
                                    f"{schema_name}_{table_name}"
                                    if engine.name == "sqlite"
                                    else table_name
                                )
                                db_schema = (
                                    None if engine.name == "sqlite" else schema_name
                                )
                                if config_obj.overwrite_stored_pat_observations:
                                    inspector = inspect(connection)
                                    if not inspector.has_table(
                                        db_table,
                                        schema=db_schema,
                                    ):
                                        create_df = batch_target.iloc[:0].copy()
                                        _logger.debug(
                                            f"Creating table {db_table} with columns: {list(create_df.columns)}",
                                        )
                                        create_df.to_sql(
                                            name=db_table,
                                            con=connection,
                                            schema=db_schema,
                                            if_exists="append",
                                            index=False,
                                        )
                                    del_query = text(
                                        f'DELETE FROM {db_table if engine.name == "sqlite" else f"{schema_name}.{table_name}"} WHERE "HospitalID" = :pat_id',
                                    )
                                    connection.execute(
                                        del_query,
                                        {"pat_id": current_pat_client_id_code},
                                    )
                                batch_target.to_sql(
                                    name=db_table,
                                    con=connection,
                                    schema=db_schema,
                                    if_exists="append",
                                    index=False,
                                )
                    except Exception as e:
                        _logger.error(f"Failed to save appointments batch to DB: {e}")
                elif not batch_target.empty:
                    os.makedirs(
                        os.path.dirname(appointments_target_path),
                        exist_ok=True,
                    )
                    batch_target.to_csv(appointments_target_path, index=False)
        else:
            batch_target = pd.read_csv(appointments_target_path)

    except Exception as e:
        error_msg = f"Error retrieving batch appointments orders: {e}"
        _logger.error(error_msg)
        raise RuntimeError(error_msg) from e

    return batch_target
