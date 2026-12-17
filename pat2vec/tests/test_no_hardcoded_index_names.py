"""Guard test: no hardcoded Elasticsearch index names in call sites.

All real-cluster index lookups must go through
``pat2vec.util.elasticsearch_index_mapping.resolve_index_name`` so that user
overrides (YAML / PAT2VEC_ELASTIC_INDEX_MAP) are honoured. This test walks
the package AST and fails if any ``index_name=``/``index=`` keyword argument
or ``*index* = "..."`` assignment uses a literal that matches a value in
``IndexMapping.DEFAULT_INDEX_MAP``.
"""

import ast
from pathlib import Path

import pat2vec
from pat2vec.util.elasticsearch_index_mapping import IndexMapping

#: Legitimate (filename, literal) exceptions, if any.
ALLOWLIST: set[tuple[str, str]] = set()

_EXCLUDED_DIR_PARTS = {"__pycache__", "tests"}

_EXCLUDED_RELATIVE_PATHS = {
    Path("util/dummy_data_generation"),
    Path("util/get_dummy_data_cohort_searcher.py"),
    Path("util/get_dummy_data_medcat_annotation.py"),
    Path("util/elasticsearch_index_mapping.py"),
}

_PACKAGE_DIR = Path(pat2vec.__file__).parent
_INDEX_NAMES = {v for v in IndexMapping.DEFAULT_INDEX_MAP.values() if v}


def _is_excluded(relative_path: Path) -> bool:
    if any(part in _EXCLUDED_DIR_PARTS for part in relative_path.parts):
        return True
    return any(
        relative_path == excluded or str(relative_path).startswith(str(excluded) + "/")
        for excluded in _EXCLUDED_RELATIVE_PATHS
    )


def _find_offenders() -> list[tuple[str, int, str]]:
    offenders: list[tuple[str, int, str]] = []
    for py_file in sorted(_PACKAGE_DIR.rglob("*.py")):
        relative_path = py_file.relative_to(_PACKAGE_DIR)
        if _is_excluded(relative_path):
            continue
        try:
            tree = ast.parse(py_file.read_text())
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                for keyword in node.keywords:
                    if (
                        keyword.arg in ("index_name", "index")
                        and isinstance(keyword.value, ast.Constant)
                        and isinstance(keyword.value.value, str)
                        and keyword.value.value in _INDEX_NAMES
                        and (str(relative_path), keyword.value.value) not in ALLOWLIST
                    ):
                        offenders.append(
                            (str(relative_path), node.lineno, keyword.value.value),
                        )
            elif isinstance(node, ast.Assign):
                if not (
                    isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)
                    and node.value.value in _INDEX_NAMES
                ):
                    continue
                for target in node.targets:
                    if (
                        isinstance(target, ast.Name)
                        and "index" in target.id.lower()
                        and (str(relative_path), node.value.value) not in ALLOWLIST
                    ):
                        offenders.append(
                            (str(relative_path), node.lineno, node.value.value),
                        )
    return offenders


def test_no_hardcoded_index_names():
    offenders = _find_offenders()
    assert not offenders, (
        "Hardcoded Elasticsearch index names found; use "
        "resolve_index_name(method_key, fallback=...) instead:\n"
        + "\n".join(f"{file}:{line}: {literal!r}" for file, line, literal in offenders)
    )


if __name__ == "__main__":
    import pytest

    raise SystemExit(pytest.main([__file__, "-v"]))
