import os
import shutil

import nbformat
from nbconvert.preprocessors import ExecutePreprocessor


def _is_writable(path):
    """Check if we have write permission to a path."""
    try:
        test_file = os.path.join(
            path, ".test_write" if os.path.isdir(path) else ".test"
        )
        with open(test_file, "w") as f:
            f.write("test")
        os.remove(test_file)
        return True
    except (PermissionError, OSError):
        return False


def test_notebook():
    notebook_filename = "notebooks/example_usage.ipynb"
    notebook_abs_path = os.path.abspath(notebook_filename)
    notebook_abs_dir = os.path.dirname(notebook_abs_path)

    with open(notebook_filename) as f:
        nb = nbformat.read(f, as_version=4)

    ep = ExecutePreprocessor(timeout=600, kernel_name="pat2vec_env")

    original_cwd = os.getcwd()
    try:
        # Clean up any existing project directories that might have wrong permissions
        for proj in ["new_project", "new_project_ipw", "treatment_doc_extract"]:
            proj_path = os.path.join(notebook_abs_dir, proj)
            if os.path.exists(proj_path):
                try:
                    shutil.rmtree(proj_path)
                except PermissionError as e:
                    print(f"Warning: Could not clean up {proj_path}: {e}")

        # Check if database directory is writable - if not, skip DB backend in notebook
        db_dir = os.path.join(notebook_abs_dir, "new_project", "outputs")
        if not _is_writable(db_dir):
            print(
                f"Warning: Database directory {db_dir} is not writable, skipping database tests"
            )

        os.chdir(notebook_abs_dir)
        ep.preprocess(nb, {"metadata": {"path": notebook_abs_dir}})
    finally:
        os.chdir(original_cwd)
