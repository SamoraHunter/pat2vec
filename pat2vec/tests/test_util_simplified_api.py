"""Tests for the simplified pat2vec API."""

import os
import shutil
import tempfile
import unittest

import pandas as pd
import pytest
from sqlalchemy import create_engine


class TestSimplifiedAPI(unittest.TestCase):
    """Unit tests for Pat2VecProject simplified API."""

    def setUp(self):
        """Set up temporary test directory and sample database."""
        self.test_dir = tempfile.mkdtemp()

    def tearDown(self):
        """Clean up temporary resources."""
        shutil.rmtree(self.test_dir)

    def test_load_project_classmethod(self):
        """Test load_project creates correct instance from db path."""
        from pat2vec.util.simplified_api import Pat2VecProject

        # Create a dummy db file
        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "patients.sqlite")

        # Touch the database file (create empty file first so it exists)
        with open(db_path, "w") as _:
            pass

        p2v = Pat2VecProject.load_project(db_path)

        assert p2v.proj_name == "test_project"
        assert p2v.db_path == db_path

    def test_load_project_with_nested_path(self):
        """Test load_project with deeply nested path."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(
            self.test_dir,
            "deep",
            "nested",
            "project_alpha",
            "outputs",
        )
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "data.db")

        # Touch the database file (create empty file first so it exists)
        with open(db_path, "w") as _:
            pass

        p2v = Pat2VecProject.load_project(db_path)

        assert p2v.proj_name == "project_alpha"
        assert "project_alpha" in p2v.db_path

    def test_load_project_file_not_found(self):
        """Test load_project raises FileNotFoundError for missing db."""
        from pat2vec.util.simplified_api import Pat2VecProject

        nonexistent = os.path.join(self.test_dir, "nonexistent.sqlite")

        with pytest.raises(FileNotFoundError):
            _ = Pat2VecProject.load_project(nonexistent)

    def test_get_features_simple_file_not_found(self):
        """Test get_all_features_simple raises FileNotFoundError."""
        from pat2vec.util.simplified_api import get_all_features_simple

        nonexistent = os.path.join(self.test_dir, "nonexistent.sqlite")

        with pytest.raises(FileNotFoundError):
            _ = get_all_features_simple(nonexistent)

    def test_build_docs_simple_file_not_found(self):
        """Test build_merged_docs_simple raises FileNotFoundError."""
        from pat2vec.util.simplified_api import build_merged_docs_simple

        nonexistent = os.path.join(self.test_dir, "nonexistent.sqlite")

        with pytest.raises(FileNotFoundError):
            _ = build_merged_docs_simple(nonexistent)

    def test_build_annots_simple_file_not_found(self):
        """Test build_merged_annots_simple raises FileNotFoundError."""
        from pat2vec.util.simplified_api import build_merged_annots_simple

        nonexistent = os.path.join(self.test_dir, "nonexistent.sqlite")

        with pytest.raises(FileNotFoundError):
            _ = build_merged_annots_simple(nonexistent)

    def test_pat2vec_project_get_features_empty_db(self):
        """Test Pat2VecProject.get_features returns empty df for empty db."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        # Touch the database file first (create empty file so it exists)
        with open(db_path, "w") as _:
            pass

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        result = p2v.get_features()

        assert isinstance(result, pd.DataFrame)

    def test_pat2vec_project_build_methods(self):
        """Test Pat2VecProject build methods return file paths."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        # Create database with patient list
        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": ["P1", "P2"]})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        docs_result = p2v.build_documents()
        annots_result = p2v.build_annotations()

        assert isinstance(docs_result, str)
        assert isinstance(annots_result, str)

    def test_pat2vec_project_with_overwrite_flag(self):
        """Test build methods respect overwrite parameter."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        # Create database with patient list
        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": ["P1"]})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        # First call creates file
        docs_result1 = p2v.build_documents(overwrite=True)

        # Second call with overwrite=False should return same path (no rebuild)
        docs_result2 = p2v.build_documents(overwrite=False)

        assert docs_result1 == docs_result2

    def test_helper_functions_direct_usage(self):
        """Test that helper functions can be used directly."""
        from pat2vec.util.simplified_api import (
            build_merged_docs_simple,
            get_all_features_simple,
        )

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        # Create empty database
        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": []})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        # Test each helper function
        docs_result = build_merged_docs_simple(db_path, proj_name="test_project")
        assert isinstance(docs_result, str)

        features_result = get_all_features_simple(db_path, proj_name="test_project")
        assert isinstance(features_result, pd.DataFrame)

    def test_extract_features_simple_empty_db(self):
        """Test extract_all_features_simple handles empty database."""
        from pat2vec.util.simplified_api import extract_all_features_simple

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": []})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        result = extract_all_features_simple(db_path, proj_name="test_project")
        assert isinstance(result, int)
        assert result == 0

    def test_extract_features_simple_with_patients(self):
        """Test extract_all_features_simple processes patients from database."""
        from pat2vec.util.simplified_api import extract_all_features_simple

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": ["P1", "P2"]})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        result = extract_all_features_simple(db_path, proj_name="test_project")
        assert isinstance(result, int)
        assert result == 2

    def test_pat2vec_project_extract_features(self):
        """Test Pat2VecProject.extract_features method."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": ["P1"]})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        result = p2v.extract_features()
        assert isinstance(result, int)
        assert result == 1

    def test_pat2vec_project_get_patient_list(self):
        """Test Pat2VecProject.get_patient_list retrieves patient IDs."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        df = pd.DataFrame({"client_idcode": ["P1", "P2", "P3"]})
        df.to_sql("features_features", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        patient_list = p2v.get_patient_list()
        assert isinstance(patient_list, list)
        assert len(patient_list) == 3
        assert "P1" in patient_list
        assert "P2" in patient_list
        assert "P3" in patient_list

    def test_pat2vec_project_get_patient_list_from_demographics(self):
        """Test Pat2VecProject.get_patient_list falls back to raw_demographics."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        # Only demographics table (not features)
        df = pd.DataFrame({"client_idcode": ["P4", "P5"]})
        df.to_sql("raw_data_raw_demographics", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        patient_list = p2v.get_patient_list()
        assert isinstance(patient_list, list)
        assert len(patient_list) == 2
        assert "P4" in patient_list
        assert "P5" in patient_list

    def test_pat2vec_project_get_patient_list_no_data(self):
        """Test Pat2VecProject.get_patient_list raises RuntimeError for empty db."""
        from pat2vec.util.simplified_api import Pat2VecProject

        project_dir = os.path.join(self.test_dir, "test_project", "outputs")
        os.makedirs(project_dir)
        db_path = os.path.join(project_dir, "db.sqlite")

        engine = create_engine(f"sqlite:///{db_path}")
        # Empty database with no patient data
        df = pd.DataFrame({"other_col": ["value"]})
        df.to_sql("some_table", engine, index=False)
        engine.dispose()

        p2v = Pat2VecProject(proj_name="test_project", db_path=db_path)

        with pytest.raises(RuntimeError):
            _ = p2v.get_patient_list()


if __name__ == "__main__":
    unittest.main()
