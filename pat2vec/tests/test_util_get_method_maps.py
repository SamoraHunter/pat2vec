import unittest

from pat2vec.util.get_method_default_fields_map import (
    get_all_method_default_fields,
    get_default_fields_for_method,
)
from pat2vec.util.get_method_index_map import get_index_for_method


class TestMethodMaps(unittest.TestCase):
    def test_get_default_fields_for_method(self):
        self.assertIsNotNone(get_default_fields_for_method("get_current_pat_bloods"))
        self.assertIsNone(get_default_fields_for_method("non_existent"))

    def test_get_all_method_default_fields(self):
        res = get_all_method_default_fields()
        self.assertIn("get_appointments", res)
        self.assertIn("get_deprivation_index", res)

    def test_get_index_for_method(self):
        # Hermetic: ignore any ambient env/YAML overrides, then check defaults
        import os

        from pat2vec.util import elasticsearch_index_mapping as eim

        saved = {
            k: os.environ.pop(k, None)
            for k in ("PAT2VECELERLASTICINDEXMAP", "PAT2VEC_INDEX_MAPPINGS_FILE")
        }
        eim.refresh_index_mapping()
        try:
            self.assertEqual(get_index_for_method("get_demo"), "epr_documents")
        finally:
            for k, v in saved.items():
                if v is not None:
                    os.environ[k] = v
            eim.refresh_index_mapping()

    def test_get_index_for_method_default_value(self):
        # ...while the built-in default stays stable even if overrides are active
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        self.assertEqual(
            IndexMapping.DEFAULT_INDEX_MAP["get_demo"],
            "epr_documents",
        )
