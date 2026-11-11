"""Pat2VecProject class for simplified API."""

import os
from pathlib import Path


class Pat2VecProject:
    """High-level interface for loading existing pat2vec projects.

    Users just point to their database file and work with the data -
    no config objects needed!

    Example:
        >>> from pat2vec.util.simplified_api import Pat2VecProject
        >>> p2v = Pat2VecProject.load_project("my_project/outputs/db.sqlite")
        >>> features_df = p2v.get_features()
        >>> docs_path = p2v.build_documents()

    """

    def __init__(self, proj_name: str, db_path: str):
        """Initialize project with name and database path.

        Args:
            proj_name: Project name
            db_path: Path to SQLite database file

        """
        self.proj_name = proj_name
        self.db_path = os.path.abspath(db_path)

    @classmethod
    def load_project(cls, db_path: str) -> "Pat2VecProject":
        """Load an existing project from its database path.

        Args:
            db_path: Path to SQLite database file
                (e.g., "my_project/outputs/patients.sqlite")

        Returns:
            Pat2VecProject instance

        Raises:
            FileNotFoundError: If database file does not exist
            ValueError: If path structure is unexpected

        """
        db_path = os.path.abspath(db_path)

        # If path is a directory, look for .db files in it
        if os.path.isdir(db_path):
            db_files = list(Path(db_path).glob("*.db")) + list(
                Path(db_path).glob("*.sqlite"),
            )
            if len(db_files) == 1:
                db_path = db_files[0]

            elif len(db_files) > 1:
                msg = (
                    f"Directory {db_path} contains multiple .db/.sqlite files: {db_files}. "
                    "Specify the full path to your SQLite .db file."
                )
                raise ValueError(msg)
            else:
                msg = (
                    f"No database file (.db or .sqlite) found in directory {db_path}. "
                    "Specify the full path to your SQLite .db file. "
                    "Example: 'my_project/outputs/patients.sqlite'"
                )
                raise FileNotFoundError(msg)

        if not os.path.exists(db_path):
            msg = f"Database file not found: {db_path}"
            raise FileNotFoundError(msg)

        try:
            proj_name = os.path.basename(Path(db_path).parent.parent)
        except Exception as e:
            msg = (
                f"Could not infer project name from path: {db_path}. "
                "Expected structure: path/to/project/outputs/db.sqlite"
            )
            raise ValueError(msg) from e

        return cls(proj_name=proj_name, db_path=db_path)

    def get_features(self):
        """Retrieve all patient feature vectors from the database."""
        from pat2vec.util.simplified_api.build_methods import get_all_features_simple

        return get_all_features_simple(self.db_path, self.proj_name)

    def get_patient_list(self) -> list[str]:
        """Get a list of unique patient IDs from the database.

        This method efficiently retrieves patient IDs without loading large tables
        like epr_documents (which can have millions of rows). It checks multiple
        tables in order of preference, prioritizing smaller tables first:
        1. features_features (smallest)
        2. raw_demographics
        3. raw_bloods
        4. raw_drugs
        5. raw_epr_docs (last resort, largest)

        Returns:
            List of unique patient IDs (client_idcode values)

        Raises:
            RuntimeError: If no patient data found in any accessible table

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> patient_ids = p2v.get_patient_list()
            >>> print(f"Found {len(patient_ids)} patients")

        """
        import logging
        from pathlib import Path

        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        logger = logging.getLogger(__name__)

        parts = Path(self.db_path).parts
        try:
            idx = parts.index("outputs")
            proj_root = str(Path(*parts[:idx]))
        except ValueError:
            proj_root = None

        config_obj = get_config_for_db(
            self.db_path,
            self.proj_name,
            root_path=proj_root,
        )

        with config_obj.db_engine.connect() as connection:
            id_column = (
                getattr(config_obj, "patient_id_column_name", "client_idcode")
                or "client_idcode"
            )

            tables = self.list_tables()

            for table_pattern, description in [
                ("features_features", "Features"),
                ("raw_demographics", "Demographics"),
                ("raw_bloods", "Bloods"),
                ("raw_drugs", "Drugs"),
                ("raw_epr_docs", "EPR Documents"),
            ]:
                table_matches = [
                    t
                    for t in tables
                    if t == table_pattern
                    or t.startswith(
                        ("raw_data_" + table_pattern, "annotations_" + table_pattern),
                    )
                ]

                if not table_matches:
                    continue

                logger.info(f"Checking {description} table for patient list")

                table_name = table_matches[0]
                sql = text(
                    f'SELECT DISTINCT "{id_column}" FROM "{table_name}" WHERE "{id_column}" IS NOT NULL',
                )

                try:
                    result = pd.read_sql(sql, connection)
                    patient_list = result[id_column].dropna().tolist()

                    if patient_list:
                        logger.info(
                            f"Got {len(patient_list)} patients from {description} table",
                        )
                        return patient_list
                except Exception:
                    continue

            error_msg = (
                f"No patient data found in database. "
                f"Checked tables: {tables}. "
                f"Ensure the database contains patient records."
            )
            raise RuntimeError(error_msg)

    def get_epr_docs(self) -> "pd.DataFrame":
        """Load epr_documents table into a DataFrame.

        Returns:
            pandas DataFrame with EPR document records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_epr = p2v.get_epr_docs()
            >>> print(f"Loaded {len(df_epr)} EPR documents")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_epr_docs"'),
                connection,
            )

    def get_mct_docs(self) -> "pd.DataFrame":
        """Load raw_mct_docs table into a DataFrame.

        Returns:
            pandas DataFrame with MCT document records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_mct = p2v.get_mct_docs()
            >>> print(f"Loaded {len(df_mct)} MCT documents")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_mct_docs"'),
                connection,
            )

    def get_textual_obs(self) -> "pd.DataFrame":
        """Load raw_textual_obs table into a DataFrame.

        Returns:
            pandas DataFrame with textual observation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_text = p2v.get_textual_obs()
            >>> print(f"Loaded {len(df_text)} textual observations")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_textual_obs"'),
                connection,
            )

    def get_bloods(self) -> "pd.DataFrame":
        """Load raw_bloods table into a DataFrame.

        Returns:
            pandas DataFrame with blood observations records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_bloods = p2v.get_bloods()
            >>> print(f"Loaded {len(df_bloods)} blood observations")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_bloods"'),
                connection,
            )

    def get_drugs(self) -> "pd.DataFrame":
        """Load raw_drugs table into a DataFrame.

        Returns:
            pandas DataFrame with drug records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_drugs = p2v.get_drugs()
            >>> print(f"Loaded {len(df_drugs)} drug records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_drugs"'),
                connection,
            )

    def get_diagnostics(self) -> "pd.DataFrame":
        """Load raw_diagnostics table into a DataFrame.

        Returns:
            pandas DataFrame with diagnostic records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_diag = p2v.get_diagnostics()
            >>> print(f"Loaded {len(df_diag)} diagnostic records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_diagnostics"'),
                connection,
            )

    def get_news(self) -> "pd.DataFrame":
        """Load raw_news table into a DataFrame.

        Returns:
            pandas DataFrame with NEWS (National Early Warning Score) records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_news = p2v.get_news()
            >>> print(f"Loaded {len(df_news)} NEWS records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_news"'),
                connection,
            )

    def get_bmi(self) -> "pd.DataFrame":
        """Load raw_bmi table into a DataFrame.

        Returns:
            pandas DataFrame with BMI records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_bmi = p2v.get_bmi()
            >>> print(f"Loaded {len(df_bmi)} BMI records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_bmi"'),
                connection,
            )

    def get_height(self) -> "pd.DataFrame":
        """Load raw_height table into a DataFrame.

        Returns:
            pandas DataFrame with height records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_height = p2v.get_height()
            >>> print(f"Loaded {len(df_height)} height records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_height"'),
                connection,
            )

    def get_weight(self) -> "pd.DataFrame":
        """Load raw_weight table into a DataFrame.

        Returns:
            pandas DataFrame with weight records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_weight = p2v.get_weight()
            >>> print(f"Loaded {len(df_weight)} weight records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_weight"'),
                connection,
            )

    def get_demographics(self) -> "pd.DataFrame":
        """Load raw_demographics table into a DataFrame.

        Returns:
            pandas DataFrame with demographic records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_demo = p2v.get_demographics()
            >>> print(f"Loaded {len(df_demo)} demographic records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_demographics"'),
                connection,
            )

    def get_obs(self) -> "pd.DataFrame":
        """Load raw_obs table into a DataFrame.

        Returns:
            pandas DataFrame with observation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_obs = p2v.get_obs()
            >>> print(f"Loaded {len(df_obs)} observation records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_obs"'),
                connection,
            )

    def get_smoking(self) -> "pd.DataFrame":
        """Load raw_smoking table into a DataFrame.

        Returns:
            pandas DataFrame with smoking status records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_smoking = p2v.get_smoking()
            >>> print(f"Loaded {len(df_smoking)} smoking records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_smoking"'),
                connection,
            )

    def get_vte_status(self) -> "pd.DataFrame":
        """Load raw_vte table into a DataFrame.

        Returns:
            pandas DataFrame with VTE status records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_vte = p2v.get_vte_status()
            >>> print(f"Loaded {len(df_vte)} VTE status records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_vte"'),
                connection,
            )

    def get_hosp_site(self) -> "pd.DataFrame":
        """Load raw_hospsite table into a DataFrame.

        Returns:
            pandas DataFrame with hospital site records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_hosp = p2v.get_hosp_site()
            >>> print(f"Loaded {len(df_hosp)} hospital site records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_hospsite"'),
                connection,
            )

    def get_core_resus(self) -> "pd.DataFrame":
        """Load raw_resus table into a DataFrame.

        Returns:
            pandas DataFrame with core resuscitation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_resus = p2v.get_core_resus()
            >>> print(f"Loaded {len(df_resus)} core resuscitation records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_resus"'),
                connection,
            )

    def get_covid(self) -> "pd.DataFrame":
        """Load raw_covid table into a DataFrame.

        Returns:
            pandas DataFrame with COVID records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_covid = p2v.get_covid()
            >>> print(f"Loaded {len(df_covid)} COVID records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_covid"'),
                connection,
            )

    def get_reports(self) -> "pd.DataFrame":
        """Load raw_reports table into a DataFrame.

        Returns:
            pandas DataFrame with report records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_reports = p2v.get_reports()
            >>> print(f"Loaded {len(df_reports)} report records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_reports"'),
                connection,
            )

    def get_appointments(self) -> "pd.DataFrame":
        """Load raw_appointments table into a DataFrame.

        Returns:
            pandas DataFrame with appointment records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_appts = p2v.get_appointments()
            >>> print(f"Loaded {len(df_appts)} appointment records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_appointments"'),
                connection,
            )

    def get_ascribe_translog(self) -> "pd.DataFrame":
        """Load raw_ascribe_translog table into a DataFrame.

        Returns:
            pandas DataFrame with ascribe translog records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_translog = p2v.get_ascribe_translog()
            >>> print(f"Loaded {len(df_translog)} ascribe translog records")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "raw_data_raw_ascribe_translog"'),
                connection,
            )

    def get_epr_annotations(self) -> "pd.DataFrame":
        """Load annotations_ann_epr_docs table into a DataFrame.

        Returns:
            pandas DataFrame with EPR annotation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_ann = p2v.get_epr_annotations()
            >>> print(f"Loaded {len(df_ann)} EPR annotations")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "annotations_ann_epr_docs"'),
                connection,
            )

    def get_mct_annotations(self) -> "pd.DataFrame":
        """Load annotations_ann_mct_docs table into a DataFrame.

        Returns:
            pandas DataFrame with MCT annotation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_ann = p2v.get_mct_annotations()
            >>> print(f"Loaded {len(df_ann)} MCT annotations")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "annotations_ann_mct_docs"'),
                connection,
            )

    def get_textual_obs_annotations(self) -> "pd.DataFrame":
        """Load annotations_ann_textual_obs table into a DataFrame.

        Returns:
            pandas DataFrame with textual observation annotation records

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> df_ann = p2v.get_textual_obs_annotations()
            >>> print(f"Loaded {len(df_ann)} textual observation annotations")

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            return pd.read_sql(
                text('SELECT * FROM "annotations_ann_textual_obs"'),
                connection,
            )

    def list_tables(self) -> list[str]:
        """List all tables in the database.

        Returns:
            List of table names

        Examples:
            >>> p2v = Pat2VecProject.load_project("project/outputs/db.sqlite")
            >>> tables = p2v.list_tables()
            >>> print(tables)

        """
        import pandas as pd
        from sqlalchemy import text

        from pat2vec.util.simplified_api.database import get_config_for_db

        config_obj = get_config_for_db(self.db_path, self.proj_name)

        with config_obj.db_engine.connect() as connection:
            result = pd.read_sql(
                text(
                    "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name;",
                ),
                connection,
            )
            return result["name"].tolist()

    def build_documents(
        self,
        overwrite: bool = False,
        chunk_size: int = 1,
        deduplicate: bool = False,
    ) -> str:
        """Build merged document dataframe.

        Args:
            overwrite: If True, rebuild even if output file exists
            chunk_size: Number of patients per chunk
            deduplicate:
                If True, removes duplicate rows based on body_analysed column
                with detailed logging

        Returns:
            Path to output CSV file containing merged documents

        """
        from pat2vec.util.simplified_api.data_sources import build_merged_docs_simple

        return build_merged_docs_simple(
            self.db_path,
            self.proj_name,
            overwrite,
            chunk_size,
            deduplicate,
        )

    def build_annotations(
        self,
        overwrite: bool = False,
        deduplicate: bool = False,
    ) -> str:
        """Build merged annotation dataframe.

        Args:
            overwrite: If True, rebuild even if output file exists
            deduplicate:
                If True, removes duplicate rows based on identifier columns
                with detailed logging

        Returns:
            Path to output CSV file containing merged annotations

        """
        from pat2vec.util.simplified_api.data_sources import build_merged_annots_simple

        return build_merged_annots_simple(
            self.db_path,
            self.proj_name,
            overwrite,
            deduplicate,
        )

    def build_bloods(self, overwrite: bool = False) -> str:
        """Build merged bloods dataframe.

        Args:
            overwrite: If True, rebuild even if output file exists

        Returns:
            Path to output CSV file containing merged bloods data

        """
        from pat2vec.util.simplified_api.data_sources import build_merged_bloods_simple

        return build_merged_bloods_simple(self.db_path, self.proj_name, overwrite)

    def extract_features(self) -> int:
        """Extract all patient features by running the pat2vec pipeline.

        Returns:
            Number of patients processed

        """
        from pat2vec.util.simplified_api.build_methods import (
            extract_all_features_simple,
        )

        return extract_all_features_simple(self.db_path, self.proj_name)

    def get_config(self):
        """Get configuration object for the project.

        Returns:
            Config object with db_engine and root_path attributes set
            for use with post-processing methods

        """
        from pathlib import Path

        from pat2vec.util.simplified_api import database

        parts = Path(self.db_path).parts
        try:
            idx = parts.index("outputs")
            proj_root = str(Path(*parts[:idx]))
        except ValueError:
            proj_root = None

        return database.get_config_for_db(
            self.db_path,
            self.proj_name,
            root_path=proj_root,
        )
