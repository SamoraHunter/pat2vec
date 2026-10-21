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

    def build_documents(self, overwrite: bool = False, chunk_size: int = 1) -> str:
        """Build merged document dataframe.

        Args:
            overwrite: If True, rebuild even if output file exists
            chunk_size: Number of patients per chunk

        Returns:
            Path to output CSV file containing merged documents

        """
        from pat2vec.util.simplified_api.data_sources import build_merged_docs_simple

        return build_merged_docs_simple(
            self.db_path,
            self.proj_name,
            overwrite,
            chunk_size,
        )

    def build_annotations(self, overwrite: bool = False) -> str:
        """Build merged annotation dataframe.

        Args:
            overwrite: If True, rebuild even if output file exists

        Returns:
            Path to output CSV file containing merged annotations

        """
        from pat2vec.util.simplified_api.data_sources import build_merged_annots_simple

        return build_merged_annots_simple(self.db_path, self.proj_name, overwrite)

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
