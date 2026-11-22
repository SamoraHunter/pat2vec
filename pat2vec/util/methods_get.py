# Use the modern standard library for timezones
import logging
import os
import pickle
import subprocess
from datetime import datetime, timedelta
from enum import Enum
from io import StringIO
from os.path import exists
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import paramiko
from colorama import Fore, Style
from dateutil.parser import parse
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    TextColumn,
    TimeRemainingColumn,
)
from tqdm import tqdm

from pat2vec.util.generate_date_list import generate_date_list

RICH_AVAILABLE = True

logger = logging.getLogger(__name__)
# Configure basic logging
logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")


def list_dir_wrapper(path: str, config_obj: Any = None) -> list[str]:
    """Lists the contents of a directory, either locally or remotely via SFTP.

    This function acts as a wrapper around `os.listdir` and `sftp.listdir`
    to provide a consistent interface for listing directory contents based on
    the `remote_dump` setting in the configuration object.

    Args:
    ----
        path: The path to the directory to list.
        config_obj: The configuration object containing SFTP credentials and
            settings if `remote_dump` is True.

    Returns:
    -------
        A list of filenames in the specified directory.

    """
    hostname = getattr(config_obj, "hostname", None)
    username = getattr(config_obj, "username", None)
    password = getattr(config_obj, "password", None)
    remote_dump = getattr(config_obj, "remote_dump", False) is True
    share_sftp = getattr(config_obj, "share_sftp", False)
    sftp_obj = getattr(config_obj, "sftp_obj", None)
    sftp_client = None
    ssh_client = None
    if remote_dump:
        if not share_sftp:
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            try:
                ssh_client.connect(
                    hostname=hostname,
                    username=username,
                    password=password,
                )
                sftp_client = ssh_client.open_sftp()
                sftp_obj = sftp_client
            except Exception:
                ssh_client.close()
                raise

        try:
            res = sftp_obj.listdir(path)
        except (OSError, FileNotFoundError):
            res = []

        if not share_sftp:
            if sftp_client:
                sftp_client.close()
            if ssh_client:
                ssh_client.close()

        return res
    if os.path.exists(path):
        return os.listdir(path)
    return []


def convert_timestamp_to_tuple(timestamp: str) -> tuple[int, int]:
    """Converts a timestamp string to a (year, month) tuple.

    Args:
    ----
        timestamp: The timestamp string to convert, expected in the format
            `%Y-%m-%dT%H:%M:%S.%f%z`.

    Returns:
    -------
        A tuple containing the year and month as integers.

    """
    # use the imported parse function for more robust timestamp conversion
    dt = parse(timestamp)
    return (dt.year, dt.month)


def enum_target_date_vector(
    target_date_range: tuple[int, int, int],
    current_pat_client_id_code: str,
    config_obj: Any,
) -> pd.DataFrame:
    """Creates a one-hot encoded date vector for a target date.

    Args:
    ----
        target_date_range: A tuple of (year, month, day) for the target date.
        current_pat_client_id_code: The patient's ID.
        config_obj: The configuration object.

    Returns:
    -------
        A single-row DataFrame with a one-hot encoded column for the target date.

    """
    empty_date_vector = get_empty_date_vector(config_obj=config_obj)

    empty_date_vector.at[0, str(target_date_range) + "_date_time_stamp"] = 1

    empty_date_vector["client_idcode"] = current_pat_client_id_code

    return empty_date_vector


def enum_exact_target_date_vector(
    target_date_range: tuple[int, int, int],
    current_pat_client_id_code: str,
    config_obj: Any,
) -> pd.DataFrame:
    """Creates a one-hot encoded date vector for a specific target date.

    Args:
    ----
        target_date_range: A tuple of (year, month, day) for the target date.
        current_pat_client_id_code: The patient's ID.
        config_obj: The configuration object (currently unused).

    Returns:
    -------
        A single-row DataFrame with a one-hot encoded column for the target date.

    """
    # empty_date_vector = get_empty_date_vector(config_obj=config_obj)

    empty_date_vector = pd.DataFrame(
        columns=["client_idcode", str(target_date_range) + "_date_time_stamp"],
    )

    empty_date_vector[str(target_date_range) + "_date_time_stamp"] = 1

    empty_date_vector.at[0, str(target_date_range) + "_date_time_stamp"] = 1

    empty_date_vector["client_idcode"] = current_pat_client_id_code

    return empty_date_vector


def dump_results(file_data: Any, path: str, config_obj: Any = None) -> None:
    """Saves data to a file using pickle, either locally or remotely via SFTP.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without saving to file.

    Args:
    ----
        file_data: The Python object to be pickled.
        path: The destination file path.
        config_obj: The configuration object containing SFTP credentials and
            settings if `remote_dump` is True.

    """
    if config_obj and getattr(config_obj, "storage_backend", "file") == "database":
        return

    share_sftp = config_obj.share_sftp
    hostname = config_obj.hostname
    username = config_obj.username
    password = config_obj.password

    sftp_obj = config_obj.sftp_obj

    remote_dump = config_obj.remote_dump
    sftp_client = None
    ssh_client = None
    if remote_dump:
        if not share_sftp:
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_client.connect(hostname=hostname, username=username, password=password)

            sftp_client = ssh_client.open_sftp()
            sftp_obj = sftp_client

        try:
            with sftp_obj.open(path, "w") as file:
                pickle.dump(file_data, file)
        finally:
            if not share_sftp:
                if sftp_client:
                    sftp_client.close()
                if ssh_client:
                    ssh_client.close()

    else:
        with open(path, "wb") as f:
            pickle.dump(file_data, f)


class ProgressBarPhase(Enum):
    """Progress bar phase definitions that provide clear state tracking."""

    INITIAL = ("initial", "Initial setup", "cyan")
    BATCH_FETCH = ("batch_fetch", "Fetching data batches", "blue")
    DATA_CLEANING = ("data_cleaning", "Cleaning data", "blue")
    PROCESSING_PATIENT = ("processing_patient", "Processing patient", "green")
    FEATURE_EXTRACTION = ("feature_extraction", "Extracting features", "green")
    CONCATENATING = ("concatenating", "Concatenating features", "yellow")
    SAVING = ("saving", "Saving results", "yellow")
    ANNOTATING_DOCS = ("annotating_docs", "Annotating documents", "magenta")
    SAVE_ANNOTATIONS = ("save_annotations", "Saving annotations", "magenta")
    COMPLETED = ("completed", "Completed", "green")


class BatchProgressManager:
    """Rich-based progress manager for batch patient processing.

    Provides detailed progress feedback during batch operations with:
    - Current patient being processed
    - Total patients in batch
    - Estimated time remaining
    - Progress percentage

    Example:
        >>> config = type('Config', (), {'verbosity': 1})()
        >>> manager = BatchProgressManager(total_patients=100, config_obj=config)
        >>> with manager:
        ...     for patient_id in patient_list:
        ...         manager.update(patient_id, current_index)

    """

    def __init__(
        self,
        total_patients: int,
        config_obj: Any | None = None,
        description: str = "Processing patients",
    ):
        """Initialize batch progress manager.

        Args:
            total_patients: Total number of patients to process
            config_obj: Configuration object with verbosity setting
            description: Progress bar description text

        """
        self.total_patients = total_patients
        self.config_obj = config_obj
        self.description = description
        self._progress = None
        self._task_id = None

    def __enter__(self):
        """Start the progress bar context."""
        verbosity = getattr(self.config_obj, "verbosity", 3) if self.config_obj else 3

        if RICH_AVAILABLE and verbosity > 0:
            self._progress = Progress(
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                MofNCompleteColumn(),
                TimeRemainingColumn(),
                TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
                transient=True,
            )
            self._progress.start()
            self._task_id = self._progress.add_task(
                self.description,
                total=self.total_patients,
            )
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Stop the progress bar context."""
        if self._progress:
            self._progress.stop()

    def update(self, patient_id: str | None = None, current_index: int | None = None):
        """Update progress bar with current state.

        Args:
            patient_id: Current patient ID being processed
            current_index: Current position (0-indexed)

        """
        verbosity = getattr(self.config_obj, "verbosity", 3) if self.config_obj else 3

        if not self._progress or verbosity == 0:
            return

        update_data = {}

        if patient_id and current_index is not None and current_index >= 0:
            progress_text = (
                f"Processing patient {current_index + 1}/{self.total_patients}"
            )
            update_data["description"] = f"[cyan]{patient_id}[/cyan] [{progress_text}]"
        elif patient_id:
            update_data["description"] = f"[cyan]{patient_id}[/cyan]"
        elif current_index is not None and current_index >= 0:
            progress_text = (
                f"Processing patient {current_index + 1}/{self.total_patients}"
            )
            update_data["description"] = f"{progress_text}"

        if current_index is not None and current_index >= 0:
            self._progress.update(
                self._task_id,
                completed=current_index,
                **update_data,
            )

    def finish(self, patient_id: str | None = None):
        """Mark final patient as complete.

        Args:
            patient_id: Final patient ID that completed

        """
        verbosity = getattr(self.config_obj, "verbosity", 3) if self.config_obj else 3

        if not self._progress or verbosity == 0:
            return

        update_data = {}
        if patient_id:
            update_data["description"] = f"[green]{patient_id}[/green]"

        self._progress.update(
            self._task_id,
            completed=self.total_patients,
            **update_data,
        )


def update_pbar(
    current_pat_client_id_code: str,
    start_time: datetime,
    phase: str | ProgressBarPhase,
    description: str | None = None,
    t: tqdm | None = None,
    config_obj: Any | None = None,
    skipped_counter: int | Any | None = None,
    n_docs_to_annotate: int | None = None,
    **kwargs: Any,
) -> None:
    """Updates a tqdm progress bar with clear phase tracking and detailed status info.

    This function provides improved progress bar updates with the following features:

    1. **Phase-based updates**: Uses predefined phases instead of arbitrary strings
       to provide consistent, meaningful state information

    2. **Consolidated updates**: Reduces flicker by formatting all status info in a single call

    3. **Elapsed time display**: Shows elapsed time and inferred rate when possible

    4. **Color-coded stages**: Visual feedback based on processing stage and performance

    5. **Detailed task info**: More descriptive status messages showing what's actually happening

    Args:
    ----
        current_pat_client_id_code: The identifier of the patient currently being processed.
        start_time: The start time of the current operation (from config_obj.start_time).
        phase: Either a ProgressBarPhase enum value or string describing the current phase.
               Use ProgressBarPhase enum for best results (INITIAL, BATCH_FETCH, PROCESSING_PATIENT, etc.)
        description: Optional custom description override. If None, uses phase default.
        t: The tqdm progress bar instance to update. If None, returns immediately.
        config_obj: Configuration object with timing thresholds and settings. Required if t is not None.
        skipped_counter: Counter for skipped items (int or multiprocessing-safe value). Defaults to None.
        n_docs_to_annotate: Number of documents being annotated. Used in annotating phase.
        **kwargs: Additional keyword arguments passed through to the progress bar description.

    Example:
    -------
        # Basic usage with enum
        update_pbar(
            current_pat_client_id_code="PAT001",
            start_time=start_time,
            phase=ProgressBarPhase.BATCH_FETCH,
            t=progress_bar,
            config_obj=config,
        )

        # With multiple patients to process
        update_pbar(
            current_pat_client_id_code="PAT001",
            start_time=start_time,
            phase=ProgressBarPhase.FEATURE_EXTRACTION,
            t=progress_bar,
            config_obj=config,
            n_docs_to_annotate=len(batches),
        )

        # Custom description
        update_pbar(
            current_pat_client_id_code="PAT001",
            start_time=start_time,
            phase=ProgressBarPhase.SAVING,
            description=f"Saved {n_cols} columns in {elapsed}s",
            t=progress_bar,
            config_obj=config,
        )

    """
    if t is None:
        return

    # Check if function should be skipped based on disabled options
    skip_if_disabled = kwargs.get("skip_if_disabled", [])
    if skip_if_disabled and config_obj is not None:
        for option in skip_if_disabled:
            if not getattr(config_obj.main_options, option, False):
                return

    if config_obj is None:
        logger.warning(
            "config_obj is None, progress bar may not display timing info correctly",
        )

    # Handle phase parameter (enum or string)
    if isinstance(phase, ProgressBarPhase):
        phase_name = phase.value[0]
        default_description = phase.value[1]
        phase_color = phase.value[2]
    else:
        phase_name = str(phase)
        default_description = phase
        phase_color = "green"

    title = description if description is not None else default_description

    # Get config values for timing thresholds (if available)
    multi_process = getattr(config_obj, "multi_process", False) if config_obj else False
    slow_execution_threshold_low = (
        getattr(config_obj, "slow_execution_threshold_low", timedelta(seconds=30))
        if config_obj
        else timedelta(seconds=30)
    )
    slow_execution_threshold_high = (
        getattr(config_obj, "slow_execution_threshold_high", timedelta(minutes=1))
        if config_obj
        else timedelta(minutes=1)
    )
    slow_execution_threshold_extreme = (
        getattr(config_obj, "slow_execution_threshold_extreme", timedelta(minutes=2))
        if config_obj
        else timedelta(minutes=2)
    )

    # Determine counter display
    if multi_process:
        counter_disp = skipped_counter.value if skipped_counter is not None else 0
    else:
        counter_disp = skipped_counter if skipped_counter is not None else 0

    # Format elapsed time info
    start_time_val = (
        getattr(config_obj, "start_time", start_time) if config_obj else start_time
    )
    elapsed_time = datetime.now() - start_time_val

    if "total" in kwargs and "n" in kwargs:
        total_items = kwargs["total"]
        completed_items = kwargs["n"]
        if elapsed_time.total_seconds() > 0 and total_items > 0:
            items_per_sec = completed_items / elapsed_time.total_seconds()
            rate_str = f"{items_per_sec:.2f} items/sec"
            eta_sec = (
                (total_items - completed_items) / items_per_sec
                if items_per_sec > 0
                else 0
            )
            eta_str = (
                f"ETA: {eta_sec:.1f}s"
                if eta_sec < 3600
                else f"ETA: {eta_sec / 60:.1f}m"
            )
        else:
            rate_str = ""
            eta_str = ""
    else:
        rate_str = ""
        eta_str = ""

    # Build elapsed time string
    elapsed_str = f"{elapsed_time.total_seconds():.1f}s"

    # Determine color based on performance thresholds (descending order for priority)
    if elapsed_time > slow_execution_threshold_extreme:
        color_code = "red"
        title_colored = Fore.RED + Style.BRIGHT + title
    elif elapsed_time > slow_execution_threshold_high:
        color_code = "red"
        title_colored = Fore.RED + title
    elif elapsed_time > slow_execution_threshold_low:
        color_code = "yellow"
        title_colored = Fore.YELLOW + title
    else:
        color_code = phase_color
        title_colored = (
            getattr(Fore, phase_color.upper(), Fore.GREEN) + Style.DIM + title
        )

    # Set tqdm color (different attribute names for different tqdm versions)
    if hasattr(t, "colour"):
        t.colour = color_code
    elif hasattr(t, "color"):
        t.color = color_code

    # Build comprehensive status line with consolidated information
    status_parts = [f"[{phase_name}]"]

    # Add counter if available
    if counter_disp > 0:
        status_parts.append(f"skip:{counter_disp}")

    # Add patient ID if provided
    if current_pat_client_id_code:
        status_parts.append(current_pat_client_id_code)

    # Add title with timing info
    timing_info = f"{elapsed_str}"
    if rate_str:
        timing_info += f" ({rate_str})"
    if eta_str:
        timing_info += f", {eta_str}"

    status_parts.append(f"{title_colored} [{timing_info}]")

    # Add document count if available
    if n_docs_to_annotate is not None and n_docs_to_annotate > 0:
        status_parts.append(f"docs:{n_docs_to_annotate}")

    # Add any additional kwargs as key:value pairs
    for key, value in kwargs.items():
        if key not in ["total", "n"] and value is not None:
            if isinstance(value, (int, float)) or (
                isinstance(value, str) and len(value) < 50
            ):
                status_parts.append(f"{key}:{value}")

    # Final description string
    final_desc = " | ".join(status_parts)

    t.set_description(final_desc)
    t.refresh()


def get_free_gpu() -> tuple[int, str]:
    """Identifies and returns the GPU with the most available free memory.

    This function executes the `nvidia-smi` command-line utility to query the
    GPU memory usage.
    """
    try:
        gpu_stats = subprocess.check_output(
            ["nvidia-smi", "--format=csv", "--query-gpu=memory.used,memory.free"],
        )
    except subprocess.CalledProcessError as e:
        # Handle cases where nvidia-smi fails (e.g., exit status 18)
        logger.warning(f"nvidia-smi command failed with error: {e}. Defaulting to CPU.")
        return -1, 0
    except FileNotFoundError:
        # Handle cases where nvidia-smi is not installed or not in PATH
        logger.warning("nvidia-smi command not found. Defaulting to CPU.")
        return -1, 0

    gpu_df = pd.read_csv(
        StringIO(gpu_stats.decode("utf-8")),
        names=["memory.used", "memory.free"],
        skiprows=1,
    )
    logger.info(f"GPU usage:\n{gpu_df}")

    gpu_df["memory.free"] = gpu_df["memory.free"].map(lambda x: x.rstrip(" [MiB]"))
    idx = gpu_df["memory.free"].astype(int).idxmax()  # type: ignore
    logger.info(
        "Returning GPU{} with {} free MiB".format(idx, gpu_df.iloc[idx]["memory.free"]),
    )
    return int(idx), gpu_df.iloc[idx]["memory.free"]


def convert_date(date_string: str) -> datetime:
    """Converts a date string in 'YYYY-MM-DD' format to a datetime object.

    Args:
    ----
        date_string: The string to convert, which may include a time part
            (e.g., 'YYYY-MM-DDTHH:MM:SS').

    Returns:
    -------
        A datetime object representing the date part of the string.

    """
    date_string = date_string.split("T", maxsplit=1)[0]
    return datetime.strptime(date_string, "%Y-%m-%d")


def write_csv_wrapper(
    path: str,
    csv_file_data: pd.DataFrame | None = None,
    config_obj: Any = None,
) -> None:
    """Writes CSV data to a file either locally or remotely.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without writing.

    Args:
    ----
        path: The path to the destination CSV file.
        csv_file_data: The DataFrame to write.
        config_obj: An object containing configuration settings, including
            'remote_dump'.

    """
    if config_obj and getattr(config_obj, "storage_backend", "file") == "database":
        return

    remote_dump = config_obj.remote_dump

    if not remote_dump:
        # Write data locally
        if csv_file_data is not None:
            csv_file_data.to_csv(path, index=False)
    else:
        # Write data remotely using a custom function (write_remote)
        write_remote(path, csv_file_data, config_obj=config_obj)


def read_remote(path: str, config_obj: Any = None) -> pd.DataFrame:
    """Reads a remote CSV file via SFTP and returns a pandas DataFrame.

    Args:
    ----
        path: The remote path of the CSV file to read.
        config_obj: An object containing configuration details.

    Returns:
    -------
        The DataFrame containing the data read from the remote CSV file.

    """
    if config_obj is None:
        msg = (
            "Config object cannot be None. "
            "Please create a config_class instance before calling this method. "
            "Example: config = config_class(proj_name='my_project', start_date=(2023, 1, 1))"
        )
        raise ValueError(msg)

    hostname = config_obj.hostname
    username = config_obj.username
    password = config_obj.password
    share_sftp = config_obj.share_sftp
    sftp_client = None  # Initialize to ensure it's defined for the finally block
    if share_sftp:
        sftp_obj = config_obj.sftp_obj
    else:
        ssh_client = paramiko.SSHClient()
        ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh_client.connect(hostname=hostname, username=username, password=password)
        sftp_client = ssh_client.open_sftp()
        sftp_obj = sftp_client
    try:
        with sftp_obj.open(path, "r") as file:
            # Read CSV content into a Pandas DataFrame
            csv_content = file.read().decode("utf-8")
            return pd.read_csv(StringIO(csv_content))
    finally:
        if not share_sftp and sftp_client:
            sftp_client.close()
            ssh_client.close()


def read_csv_wrapper(path: str, config_obj: Any = None) -> pd.DataFrame:
    """Reads CSV data from a file, handling both local and remote paths.

    This function is a wrapper that calls either `pd.read_csv` for local files
    or `read_remote` for SFTP paths, based on the `remote_dump` flag in the
    configuration.

    Args:
    ----
        path: The path to the CSV file (local or remote).
        config_obj: An object containing configuration settings, including 'remote_dump'.

    Returns:
    -------
        The DataFrame containing the data read from the CSV file.

    """
    remote_dump = config_obj.remote_dump

    if not remote_dump:
        # Read data locally
        df = pd.read_csv(path)
    else:
        # Read data remotely using a custom function (read_remote)
        df = read_remote(path, config_obj=config_obj)

    return df


def create_local_folders(config_obj: Any = None) -> None:
    """Creates local project directories for storing intermediate files.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without creating folders.

    Args:
    ----
        config_obj: The configuration object containing `root_path` and
            `proj_name`.

    """
    if config_obj and config_obj.storage_backend == "database":
        return

    project_name = config_obj.proj_name

    root_path = config_obj.root_path

    pat_doc_folder_path = os.path.join(root_path, project_name, "pat_docs")
    Path(pat_doc_folder_path).mkdir(parents=True, exist_ok=True)

    pat_doc_annot_vec_folder_path = os.path.join(
        root_path,
        project_name,
        "pat_docs_annot_vecs",
    )
    Path(pat_doc_annot_vec_folder_path).mkdir(parents=True, exist_ok=True)

    merged_batches_folder_path = os.path.join(root_path, project_name, "merged_batches")
    Path(merged_batches_folder_path).mkdir(parents=True, exist_ok=True)


def create_remote_folders(config_obj: Any = None) -> None:
    """Creates remote project directories for storing intermediate files via SFTP.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without creating folders.

    Args:
    ----
        config_obj: An object containing configuration details like `root_path`,
            `proj_name`, and SFTP credentials.

    Raises:
    ------
        ValueError: If `config_obj` is not provided. See https://samorahunter.github.io/pat2vec/errors/ConfigurationValidation.html

    """
    root_path = config_obj.root_path
    project_name = config_obj.proj_name

    if config_obj is None:
        msg = (
            "Config object cannot be None. "
            "Please create a config_class instance before calling this method."
        )
        raise ValueError(msg)

    if config_obj.storage_backend == "database":
        return

    hostname = config_obj.hostname
    username = config_obj.username
    password = config_obj.password
    share_sftp = config_obj.share_sftp
    sftp_client = None  # Initialize for the finally block
    if share_sftp:
        sftp_obj = config_obj.sftp_obj
    else:
        ssh_client = paramiko.SSHClient()
        ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh_client.connect(hostname=hostname, username=username, password=password)
        sftp_client = ssh_client.open_sftp()
        sftp_obj = sftp_client
    try:
        pat_doc_folder_path = root_path + "/" + project_name + "/pat_docs/"
        pat_doc_annot_vec_folder_path = (
            root_path + "/" + project_name + "/pat_docs_annot_vecs/"
        )
        merged_batches_folder_path = root_path + "/" + project_name + "/merged_batches/"

        try:
            sftp_obj.stat(pat_doc_folder_path)
        except FileNotFoundError:
            sftp_obj.mkdir(pat_doc_folder_path)

        try:
            sftp_obj.stat(pat_doc_annot_vec_folder_path)
        except FileNotFoundError:
            sftp_obj.mkdir(pat_doc_annot_vec_folder_path)

        try:
            sftp_obj.stat(merged_batches_folder_path)
        except FileNotFoundError:
            sftp_obj.mkdir(merged_batches_folder_path)

    finally:
        if not share_sftp and sftp_client:
            sftp_client.close()
            ssh_client.close()


def create_folders_annot_csv_wrapper(config_obj: Any = None) -> None:
    """Creates folders locally or remotely based on the configuration.

    This function is a wrapper that calls either `create_local_folders` or
    `create_remote_folders` based on the `remote_dump` flag in the config.

    Args:
    ----
        config_obj: The configuration object.

    """
    # Create folders
    if not config_obj or not config_obj.remote_dump:
        # Create local folders
        create_local_folders(config_obj=config_obj)
    else:
        # Create remote folders
        create_remote_folders(config_obj=config_obj)


def get_empty_date_vector(config_obj: Any) -> pd.DataFrame:
    """Creates an empty DataFrame with one-hot encoded date columns.

    The columns are generated based on the time window settings in the
    configuration object.

    Args:
    ----
        config_obj: The configuration object with time window settings.

    Returns:
    -------
        A single-row DataFrame with columns for each date in the time window,
        initialized to 0.0.

    """
    start_date = config_obj.start_date
    years = config_obj.years
    months = config_obj.months
    days = config_obj.days
    interval_window_delta = config_obj.time_window_interval_delta

    combinations = generate_date_list(
        start_date,
        years,
        months,
        days,
        interval_window_delta,
        config_obj=config_obj,
    )

    combinations = [str(item) + "_" + "date_time_stamp" for item in combinations]

    return pd.DataFrame(data=0.0, index=np.arange(1), columns=combinations).astype(
        float,
    )


def sftp_exists(path: str, config_obj: Any) -> bool:
    """Checks if a file or directory exists on a remote SFTP server.

    Args:
    ----
        path: The remote path to check.
        config_obj: The configuration object containing SFTP credentials and
            settings.

    Returns:
    -------
        True if the path exists, False otherwise.

    """
    sftp_client = None
    ssh_client = None
    try:
        if config_obj.share_sftp:
            sftp_obj = config_obj.sftp_obj
        else:
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_client.connect(
                hostname=config_obj.hostname,
                username=config_obj.username,
                password=config_obj.password,
            )
            sftp_client = ssh_client.open_sftp()
            sftp_obj = sftp_client

        sftp_obj.stat(path)
        return True
    except FileNotFoundError:
        return False
    finally:
        if not config_obj.share_sftp and sftp_client:
            sftp_client.close()
            if ssh_client:
                ssh_client.close()


def exist_check(path: str, config_obj: Any = None) -> bool:
    """Checks if a file or directory exists, either locally or remotely.

    This is a wrapper around `os.path.exists` and `sftp_exists` that checks
    the `remote_dump` flag in the configuration object.

    Args:
    ----
        path: The path to check.
        config_obj: The configuration object.

    Returns:
    -------
        True if the path exists, False otherwise.

    """
    remote_dump = config_obj.remote_dump

    if remote_dump:
        return sftp_exists(path, config_obj)
    return exists(path)


def filter_stripped_list(
    stripped_list: list[str],
    config_obj: Any = None,
) -> tuple[list[str], list[str]]:
    """Filters a list of patients to exclude those already processed.

    Checks if a patient's output directory contains at least `n_pat_lines`
    files, indicating that processing for that patient is complete.

    Args:
    ----
        stripped_list: The initial list of patient IDs to process.
        config_obj: The configuration object containing paths and settings.

    Returns:
    -------
        A tuple containing two lists: the filtered list of patients to be
        processed, and the original filtered list (for reference).

    """
    strip_list = getattr(config_obj, "strip_list", False)
    current_pat_lines_path = config_obj.current_pat_lines_path
    n_pat_lines = config_obj.n_pat_lines

    if strip_list:
        completed_list = []
        unfinished_list = []

        if config_obj.verbosity > 0:
            logger.info("Stripping list...")

        # Using list_dir_wrapper handles both local and remote paths correctly
        # and respects share_sftp/sftp_obj settings for performance and testing.
        for patient_id in tqdm(stripped_list, disable=config_obj.verbosity == 0):
            try:
                files = list_dir_wrapper(
                    current_pat_lines_path + str(patient_id),
                    config_obj=config_obj,
                )
                if len(files) >= n_pat_lines:
                    completed_list.append(patient_id)
                else:
                    unfinished_list.append(patient_id)
            except Exception:
                unfinished_list.append(patient_id)

        stripped_list = completed_list
        stripped_list_start = unfinished_list
    else:
        stripped_list = []
        stripped_list_start = []

    return stripped_list, stripped_list_start


def create_folders(all_patient_list: list[str], config_obj: Any = None) -> None:
    """Creates folders for each patient in the specified paths.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without creating folders.

    Args:
    ----
        all_patient_list: List of patient IDs.
        config_obj: Configuration object containing paths and verbosity level.

    """
    if config_obj and config_obj.storage_backend == "database":
        return

    pre_annotation_path = config_obj.pre_annotation_path
    pre_annotation_path_mrc = config_obj.pre_annotation_path_mrc
    current_pat_lines_path = config_obj.current_pat_lines_path
    remote_dump = getattr(config_obj, "remote_dump", False) is True

    if not remote_dump:
        for patient_id in all_patient_list:
            for path in [
                pre_annotation_path,
                pre_annotation_path_mrc,
                config_obj.pre_epic_clinical_notes_annotation_batch_path,
                config_obj.pre_epic_clinical_notes_appointments_annotation_batch_path,
                config_obj.pre_epic_imaging_reports_annotation_batch_path,
                current_pat_lines_path,
            ]:
                folder_path = os.path.join(path, str(patient_id))
                if not os.path.exists(folder_path):
                    os.makedirs(folder_path)
    else:
        share_sftp = getattr(config_obj, "share_sftp", False)
        sftp_obj = getattr(config_obj, "sftp_obj", None)
        sftp_client = None
        ssh_client = None
        if not share_sftp or not sftp_obj:
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_client.connect(
                hostname=config_obj.hostname,
                username=config_obj.username,
                password=config_obj.password,
            )
            sftp_client = ssh_client.open_sftp()
            sftp_obj = sftp_client

        for patient_id in all_patient_list:
            for path in [
                pre_annotation_path,
                pre_annotation_path_mrc,
                config_obj.pre_epic_clinical_notes_annotation_batch_path,
                config_obj.pre_epic_clinical_notes_appointments_annotation_batch_path,
                config_obj.pre_epic_imaging_reports_annotation_batch_path,
                current_pat_lines_path,
            ]:
                folder_path = (path + "/" + str(patient_id)).replace("//", "/")
                try:
                    sftp_obj.stat(folder_path)
                except (OSError, FileNotFoundError):
                    sftp_obj.mkdir(folder_path)

        if not share_sftp:
            if sftp_client:
                sftp_client.close()
            if ssh_client:
                ssh_client.close()

    if config_obj.verbosity > 0:
        logger.info(f"Folders created: {current_pat_lines_path}...")


def create_folders_for_pat(patient_id: str, config_obj: Any = None) -> None:
    """Creates folders for a single patient in the specified paths.

    If `storage_backend` is set to 'database' in `config_obj`, this function returns without creating folders.

    Args:
    ----
        patient_id: The patient's ID.
        config_obj: Configuration object containing paths and verbosity level.

    """
    if config_obj and config_obj.storage_backend == "database":
        return

    pre_annotation_path = config_obj.pre_annotation_path
    pre_annotation_path_mrc = config_obj.pre_annotation_path_mrc
    current_pat_lines_path = config_obj.current_pat_lines_path
    remote_dump = getattr(config_obj, "remote_dump", False) is True

    if not remote_dump:
        for path in [
            pre_annotation_path,
            pre_annotation_path_mrc,
            config_obj.pre_epic_clinical_notes_annotation_batch_path,
            config_obj.pre_epic_clinical_notes_appointments_annotation_batch_path,
            config_obj.pre_epic_imaging_reports_annotation_batch_path,
            config_obj.pre_demo_batch_path,
            config_obj.pre_bloods_batch_path,
            config_obj.pre_drugs_batch_path,
            config_obj.pre_diagnostics_batch_path,
            config_obj.pre_news_batch_path,
            config_obj.pre_bmi_batch_path,
            config_obj.pre_appointments_batch_path,
            config_obj.pre_textual_obs_document_batch_path,
            config_obj.pre_document_batch_path_reports,
            config_obj.pre_document_batch_path_mct,
            current_pat_lines_path,
        ]:
            folder_path = os.path.join(path, str(patient_id))
            if not os.path.exists(folder_path):
                os.makedirs(folder_path)
    else:
        share_sftp = getattr(config_obj, "share_sftp", False)
        sftp_obj = getattr(config_obj, "sftp_obj", None)
        sftp_client = None
        ssh_client = None
        if not share_sftp or not sftp_obj:
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_client.connect(
                hostname=config_obj.hostname,
                username=config_obj.username,
                password=config_obj.password,
            )
            sftp_client = ssh_client.open_sftp()
            sftp_obj = sftp_client

        for path in [
            pre_annotation_path,
            pre_annotation_path_mrc,
            config_obj.pre_epic_clinical_notes_annotation_batch_path,
            config_obj.pre_epic_clinical_notes_appointments_annotation_batch_path,
            config_obj.pre_epic_imaging_reports_annotation_batch_path,
            current_pat_lines_path,
        ]:
            folder_path = (path + "/" + str(patient_id)).replace("//", "/")
            try:
                sftp_obj.stat(folder_path)
            except (OSError, FileNotFoundError):
                sftp_obj.mkdir(folder_path)

        if not share_sftp:
            if sftp_client:
                sftp_client.close()
            if ssh_client:
                ssh_client.close()

    if config_obj.verbosity > 0:
        logger.info(
            f"Folders created for patient {patient_id}: {current_pat_lines_path}...",
        )


def add_offset_column(
    dataframe: pd.DataFrame,
    start_column_name: str,
    offset_column_name: str,
    time_offset: timedelta | Any,
    verbose: int = 1,
) -> pd.DataFrame:
    """Adds a new column with a time offset from a starting datetime column.

    Handles multiple datetime formats flexibly.

    Args:
    ----
        dataframe: The input DataFrame.
        start_column_name: The name of the column with the starting datetime.
        offset_column_name: The name for the new column to be created.
        time_offset: The time period offset to add to the start time.
        verbose: Verbosity level (0=silent, 1=basic, 2=detailed).

    Returns:
    -------
        The modified DataFrame with the new offset column.

    """
    if start_column_name not in dataframe.columns:
        msg = (
            f"Column '{start_column_name}' does not exist. "
            f"Available columns: {list(dataframe.columns)}. "
            "Check that your input DataFrame has the expected column name."
        )
        raise ValueError(msg)

    # Create a copy to avoid modifying the original
    df = dataframe.copy()

    # Common datetime formats to try
    common_formats = [
        "%d/%m/%y %H.%M.%S",
        "%d/%m/%Y %H.%M.%S",
        "%m/%d/%y %H.%M.%S",
        "%m/%d/%Y %H.%M.%S",
        "%d/%m/%y %H:%M:%S",
        "%d/%m/%Y %H:%M:%S",
        "%m/%d/%y %H:%M:%S",
        "%m/%d/%Y %H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H.%M.%S",
        "%d-%m-%Y %H:%M:%S",
        "%d-%m-%Y %H.%M.%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H.%M.%S",
        "%d/%m/%y",
        "%m/%d/%y",
        "%d/%m/%Y",
        "%m/%d/%Y",
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%d-%m-%Y",
        "%d.%m.%Y",
        "%d.%m.%y",
        "%Y.%m.%d",
    ]

    def parse_datetime_flexible(value):
        """Try multiple methods to parse datetime"""
        if pd.isna(value):
            return pd.NaT

        # Convert to string if not already
        str_value = str(value).strip()

        # Skip if empty or 'nan'
        if not str_value or str_value.lower() in ["nan", "nat", "none", "null"]:
            return pd.NaT

        # Method 1: Try pandas to_datetime with dayfirst=True for DD/MM/YYYY format
        try:
            result = pd.to_datetime(str_value, dayfirst=True)
            if pd.notna(result):
                return result
        except Exception:
            pass

        # Method 2: Try common formats
        for fmt in common_formats:
            try:
                result = pd.to_datetime(str_value, format=fmt)
                if pd.notna(result):
                    return result
            except Exception:
                continue

        # Method 3: Try dateutil parser (fuzzy parsing) with dayfirst=True
        try:
            result = parse(str_value, fuzzy=True, dayfirst=True)
            return pd.to_datetime(result)
        except Exception:
            pass

        # Method 4: Try pandas to_datetime with errors='coerce' and dayfirst=True
        try:
            result = pd.to_datetime(str_value, errors="coerce", dayfirst=True)
            if pd.notna(result):
                return result
        except Exception:
            pass

        # If all methods fail, return NaT
        return pd.NaT

    # Apply the flexible parsing
    if verbose >= 1:
        logger.info(f"Processing {len(df)} rows for datetime conversion...")

    # Convert the datetime column
    converted_column = df[start_column_name].apply(parse_datetime_flexible)

    # Count successful conversions
    successful_conversions = converted_column.notna().sum()
    total_rows = len(df)

    if verbose >= 1:
        logger.info(
            f"Successfully converted {successful_conversions}/{total_rows} datetime values",
        )
        if successful_conversions < total_rows:
            failed_count = total_rows - successful_conversions
            logger.warning(
                f"Warning: {failed_count} values could not be converted and will be NaT",
            )

    if verbose >= 2:
        # Show some examples of the original and converted values
        logger.info("\nSample conversions:")
        sample_size = min(5, len(df))
        for i in range(sample_size):
            orig = df[start_column_name].iloc[i]
            conv = converted_column.iloc[i]
            logger.info(f"  '{orig}' -> {conv}")

    # Define a function to apply the offset
    def apply_offset(dt):
        if pd.notna(dt):
            try:
                return dt + time_offset
            except Exception as e:
                if verbose >= 2:
                    logger.error(f"Error applying offset to {dt}: {e}")
                return pd.NaT
        else:
            return pd.NaT

    # Apply the offset function to create the new column
    df[offset_column_name] = converted_column.apply(apply_offset)

    # Update the start column with the successfully converted values
    df[start_column_name] = converted_column

    # Count successful offset applications
    successful_offsets = df[offset_column_name].notna().sum()

    if verbose >= 1:
        logger.info(
            f"Successfully applied offset to {successful_offsets}/{successful_conversions} converted values",
        )

    return df


# Example usage and testing function
def test_datetime_formats():
    """Test the function with various datetime formats"""
    import pandas as pd
    from dateutil.relativedelta import relativedelta

    # Create test data with various formats
    test_data = {
        "timestamps": [
            "25/12/23 14.30.45",
            "12/25/23 14.30.45",
            "25/12/2023 14:30:45",
            "2023-12-25 14:30:45",
            "2023/12/25 14:30:45",
            "25-12-2023 14:30:45",
            "25.12.2023 14:30:45",
            "25/12/23",
            "2023-12-25",
            None,
            "invalid_date",
            "01/01/24 00.00.00",
        ],
    }

    df = pd.DataFrame(test_data)

    # Test with 1 month offset
    offset = relativedelta(months=1)

    result = add_offset_column(df, "timestamps", "offset_timestamps", offset, verbose=2)

    logger.info(
        "\nTest Results:\n%s",
        result[["timestamps", "offset_timestamps"]].to_string(),
    )

    return result


# add_offset_column(df, 'ADMISSION_DTTM', offset_column_name, time_offset)


def build_patient_dict(
    dataframe: pd.DataFrame,
    patient_id_column: str,
    start_column: str,
    end_column: str,
) -> dict[str, tuple[datetime, datetime]]:
    """Builds a dictionary mapping patient IDs to (start, end) datetime tuples.

    Args:
    ----
        dataframe: The input DataFrame.
        patient_id_column: The name of the column containing patient IDs.
        start_column: The name of the column containing start datetimes.
        end_column: The name of the column containing end datetimes.

    Returns:
    -------
        A dictionary where keys are patient IDs and values are (start, end) tuples.

    """
    if patient_id_column not in dataframe.columns:
        msg = f"Column '{patient_id_column}' does not exist."
        raise ValueError(msg)

    if start_column not in dataframe.columns:
        msg = f"Column '{start_column}' does not exist."
        raise ValueError(msg)

    if end_column not in dataframe.columns:
        msg = f"Column '{end_column}' does not exist."
        raise ValueError(msg)

    # Ensure start and end columns are datetime to avoid FutureWarning about timedelta inference
    df_cleaned = dataframe.copy()

    def _ensure_datetime(val):
        if pd.isna(val):
            return pd.NaT
        if hasattr(val, "tzinfo"):
            return val
        return pd.to_datetime(val, utc=True)

    try:
        df_cleaned[start_column] = df_cleaned[start_column].apply(_ensure_datetime)
    except (ValueError, TypeError):
        pass
    try:
        df_cleaned[end_column] = df_cleaned[end_column].apply(_ensure_datetime)
    except (ValueError, TypeError):
        pass

    # Filter rows where both start and end times are not null
    valid_rows = df_cleaned[
        df_cleaned[start_column].notna() & df_cleaned[end_column].notna()
    ]

    patient_dict = dict(
        zip(
            valid_rows[patient_id_column].tolist(),
            [
                tuple(row)
                for row in zip(
                    valid_rows[start_column],
                    valid_rows[end_column],
                    strict=False,
                )
            ],
            strict=False,
        ),
    )

    # Log skipped patients
    invalid_rows = df_cleaned[
        df_cleaned[start_column].isna() | df_cleaned[end_column].isna()
    ]
    for _, row in invalid_rows.iterrows():
        start_val = row[start_column]
        end_val = row[end_column]
        start_str = str(start_val) if pd.notna(start_val) else "NaT"
        end_str = str(end_val) if pd.notna(end_val) else "NaT"
        logger.warning(
            f"Ignoring patient {row[patient_id_column]}: start or end time is null. "
            f"start: {start_str}, end: {end_str}",
        )

    return patient_dict


def write_remote(path, csv_file, config_obj=None):
    """Writes a pandas DataFrame to a remote file via SFTP.

    Args:
    ----
        path: The remote path where the file should be written.
        csv_file: The DataFrame to be written.
        config_obj: An object containing SFTP configuration details.

    Raises:
    ------
        ValueError: If `config_obj` is not provided. See https://samorahunter.github.io/pat2vec/errors/ConfigurationValidation.html

    """
    if config_obj is None:
        msg = "Config object cannot be None."
        raise ValueError(msg)

    share_sftp = config_obj.share_sftp
    sftp_client = None
    ssh_client = None
    if share_sftp:
        sftp_obj = config_obj.sftp_obj
    else:
        ssh_client = paramiko.SSHClient()
        ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh_client.connect(
            hostname=config_obj.hostname,
            username=config_obj.username,
            password=config_obj.password,
        )
        sftp_client = ssh_client.open_sftp()
        sftp_obj = sftp_client

    with sftp_obj.open(path, "w") as file:
        csv_file.to_csv(file)

    if not share_sftp:
        if sftp_client:
            sftp_client.close()
        if ssh_client:
            ssh_client.close()
