import os

import nbformat
from nbconvert.preprocessors import ExecutePreprocessor


def test_notebook():
    notebook_filename = "notebooks/example_usage.ipynb"
    notebook_abs_path = os.path.abspath(notebook_filename)
    notebook_abs_dir = os.path.dirname(notebook_abs_path)

    with open(notebook_filename) as f:
        nb = nbformat.read(f, as_version=4)

    ep = ExecutePreprocessor(timeout=600, kernel_name="pat2vec_env")

    original_cwd = os.getcwd()
    try:
        os.chdir(notebook_abs_dir)
        ep.preprocess(nb, {"metadata": {"path": notebook_abs_dir}})
    finally:
        os.chdir(original_cwd)
