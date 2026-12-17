"""Tests for the centralized Elasticsearch index mapping configuration."""

import os
from typing import Any

import pytest


class TestIndexMapping:
    """Test cases for IndexMapping class."""

    def test_default_mapping_contains_expected_methods(self):
        """Verify default mapping includes all expected get methods."""
        from pat2vec.util.elasticsearch_index_mapping import (
            get_default_index_mapping,
        )

        mapping = get_default_index_mapping()
        method_names = mapping.get_all_mappings().keys()

        # Check several key methods are present
        assert "get_appointments" in method_names
        assert "get_current_pat_bloods" in method_names
        assert "get_demo" in method_names

    def test_get_index_for_existing_method(self):
        """Verify we can retrieve index for an existing method."""
        from pat2vec.util.elasticsearch_index_mapping import get_default_index_mapping

        mapping = get_default_index_mapping()

        assert (
            mapping.get_index_for_method("get_current_pat_bloods")
            == "basic_observations"
        )
        assert mapping.get_index_for_method("get_appointments") == "pims_apps*"

    def test_get_index_for_nonexistent_method(self):
        """Verify we get None for non-existent methods."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()

        assert mapping.get_index_for_method("nonexistent_method") is None

    def test_override_via_dict(self):
        """Verify custom mappings can be set at initialization."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        overrides = {
            "get_appointments": "pims_apps_prod_alias",
            "get_current_pat_bloods": "bloods_new_index",
        }
        mapping = IndexMapping(overrides=overrides)

        assert (
            mapping.get_index_for_method("get_appointments") == "pims_apps_prod_alias"
        )
        assert (
            mapping.get_index_for_method("get_current_pat_bloods") == "bloods_new_index"
        )

    def test_update_index_method(self):
        """Verify we can update an existing index mapping."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()

        # Default value
        assert mapping.get_index_for_method("get_appointments") == "pims_apps*"

        # Update it
        mapping.update_index("get_appointments", "pims_apps_alias_new")

        # Check updated
        assert mapping.get_index_for_method("get_appointments") == "pims_apps_alias_new"

    def test_get_all_mappings_returns_copy(self):
        """Verify get_all_mappings returns a copy, not reference."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()
        mappings1 = mapping.get_all_mappings()

        # Modify the returned dict
        mappings1["get_appointments"] = "changed"

        # Original should be unchanged
        assert mapping.get_index_for_method("get_appointments") == "pims_apps*"


class TestEnvironmentVariableOverride:
    """Test cases for environment variable based configuration."""

    def test_env_var_parse_valid_json(self):
        """Verify JSON from env var is parsed correctly."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_env_index_map

        env_input = '{"get_appointments": "my_alias", "get_demo": "another_alias"}'
        result = _parse_env_index_map(env_input)

        assert isinstance(result, dict)
        assert result["get_appointments"] == "my_alias"
        assert result["get_demo"] == "another_alias"

    def test_env_var_parse_invalid_json(self):
        """Verify invalid JSON returns None with warning."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_env_index_map

        # Invalid JSON should return None
        result = _parse_env_index_map("invalid json {")
        assert result is None

    def test_env_var_parse_not_dict(self):
        """Verify non-JSON dict values return None."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_env_index_map

        result = _parse_env_index_map('["list", "not", "dict"]')

        assert result is None


class TestGetMethodIndexMapIntegration:
    """Test integration with get_method_index_map module."""

    def test_get_index_for_method_uses_centralized_mapping(self):
        """Verify get_index_for_method uses centralized IndexMapping."""
        from pat2vec.util.get_method_index_map import (
            get_all_method_indices,
            get_index_for_method,
        )

        # Should return values from centralized mapping
        assert get_index_for_method("get_current_pat_bloods") is not None

        # Getting all indices should work
        mappings = get_all_method_indices()
        assert isinstance(mappings, dict)
        assert len(mappings) > 0

    def test_get_index_for_method_returns_expected_values(self):
        """Verify method returns correct index for known methods."""
        from pat2vec.util.get_method_index_map import get_index_for_method

        # Sample of expected values (may change with config)
        assert get_index_for_method("get_appointments") is not None
        assert get_index_for_method("get_demo") is not None


class TestIndexValidation:
    """Test cases for index name validation."""

    def test_empty_string_allowed(self):
        """Verify empty string is allowed (for special methods)."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping(overrides={"test": ""})
        assert mapping.get_index_for_method("test") == ""

    def test_wildcard_patterns_allowed(self):
        """Verify wildcard patterns like pims_apps* are allowed."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()
        assert mapping.get_index_for_method("get_appointments") == "pims_apps*"

    def test_long_index_name_warns(self, caplog):
        """Verify long index names produce warning."""
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        # Set up caplog to capture logs
        caplog.set_level(logging.WARNING)

        long_name = "a" * 300
        IndexMapping(overrides={"test": long_name})

        # Verify that a warning was logged (checking the captured log records)
        assert len(caplog.records) >= 1
        found_warning = False
        for record in caplog.records:
            if "exceeds" in str(record.getMessage()):
                found_warning = True
                break
        assert (
            found_warning
        ), f"No warning found. Captured: {[r.getMessage() for r in caplog.records]}"


class TestSerialization:
    """Test cases for serialization/deserialization."""

    def test_to_dict_returns_copy(self):
        """Verify to_dict returns a copy of internal state."""
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()
        dict1 = mapping.to_dict()

        # Modify returned dict
        dict1["get_appointments"] = "modified"

        # Original should be unchanged
        assert mapping.get_index_for_method("get_appointments") == "pims_apps*"

    def test_save_and_load_to_file(self, tmp_path):
        """Verify saving and loading index mappings works."""
        from pat2vec.util.elasticsearch_index_mapping import (
            IndexMapping,
            load_index_mapping_from_config,
            save_index_mapping_to_config,
        )

        mapping = IndexMapping()
        config_path = tmp_path / "index_mappings.json"

        # Save
        save_index_mapping_to_config(mapping, str(config_path))
        assert config_path.exists()

        # Load
        loaded = load_index_mapping_from_config(str(config_path))
        assert loaded.get_all_mappings() == mapping.get_all_mappings()

    def test_save_creates_parent_directories(self, tmp_path):
        """Verify save creates parent directories if needed."""
        from pat2vec.util.elasticsearch_index_mapping import (
            IndexMapping,
            save_index_mapping_to_config,
        )

        mapping = IndexMapping()
        config_path = tmp_path / "subdir" / "nested" / "index_mappings.json"

        save_index_mapping_to_config(mapping, str(config_path))
        assert config_path.exists()


class TestCreateIndexMappingWithAliases:
    """Test create_index_mapping_with_aliases convenience function."""

    def test_create_mapping_with_aliases(self):
        """Verify aliases can be used to create mapping."""
        from pat2vec.util.elasticsearch_index_mapping import (
            IndexMapping,
            create_index_mapping_with_aliases,
        )

        aliases = {"get_appointments": "apps_prod", "get_demo": "demo_prod"}

        mapping = create_index_mapping_with_aliases(aliases)

        assert isinstance(mapping, IndexMapping)
        assert mapping.get_index_for_method("get_appointments") == "apps_prod"
        assert mapping.get_index_for_method("get_demo") == "demo_prod"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


class TestYamlConfiguration:
    """Test cases for YAML configuration loading."""

    def test_parse_yaml_basic(self):
        """Verify basic YAML parsing works."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        yaml_content = """
get_appointments: pims_apps_alias
get_demo: demographics_prod
"""
        result = _parse_yaml_index_map(yaml_content)

        assert isinstance(result, dict)
        assert result["get_appointments"] == "pims_apps_alias"
        assert result["get_demo"] == "demographics_prod"

    def test_parse_yaml_with_comments(self):
        """Verify comments in YAML are properly ignored."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        yaml_content = """
# This is a comment
get_appointments: pims_apps_alias

# Another comment
get_demo: demographics_prod
"""
        result = _parse_yaml_index_map(yaml_content)

        assert result["get_appointments"] == "pims_apps_alias"
        assert len(result) == 2

    def test_parse_yaml_empty(self):
        """Verify empty YAML yields no mappings (falsy result)."""
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        result = _parse_yaml_index_map("")
        assert not result

    def test_load_from_yaml_file(self, tmp_path):
        """Verify loading index mappings from YAML file."""
        from pat2vec.util.elasticsearch_index_mapping import (
            load_index_mapping_from_yaml,
        )

        yaml_content = """get_appointments: pims_apps_prod
get_demo: demographics_v3"""

        config_path = tmp_path / "test_mappings.yaml"
        with open(config_path, "w") as f:
            f.write(yaml_content)

        mapping = load_index_mapping_from_yaml(str(config_path))

        assert mapping.get_index_for_method("get_appointments") == "pims_apps_prod"
        assert mapping.get_index_for_method("get_demo") == "demographics_v3"

    def test_load_nonexistent_yaml_raises(self):
        """Verify loading nonexistent YAML file raises FileNotFoundError."""
        from pat2vec.util.elasticsearch_index_mapping import (
            load_index_mapping_from_yaml,
        )

        with pytest.raises(FileNotFoundError):
            load_index_mapping_from_yaml("/nonexistent/path/index_mappings.yaml")

    def test_default_index_mapping_uses_yaml_if_available(self, tmp_path):
        """Verify get_default_index_mapping uses YAML when present."""
        import os as _os

        yaml_content = """get_appointments: yaml_test_value"""

        config_path = tmp_path / "index_mappings.yaml"
        with open(config_path, "w") as f:
            f.write(yaml_content)

        # Temporarily set working directory to tmp_path
        original_cwd = _os.getcwd()
        try:
            _os.chdir(tmp_path)

            # Need fresh import to clear cached mapping
            import importlib

            from pat2vec.util import elasticsearch_index_mapping as eim

            importlib.reload(eim)

            mapping = eim.get_default_index_mapping()
            assert mapping.get_index_for_method("get_appointments") == "yaml_test_value"
        finally:
            _os.chdir(original_cwd)

    def test_yaml_takes_lower_priority_than_env_var(self, tmp_path):
        """Verify environment variable takes precedence over YAML."""
        import os as _os

        from pat2vec.util import elasticsearch_index_mapping as eim

        yaml_content = """get_appointments: yaml_value"""
        config_path = tmp_path / "index_mappings.yaml"
        with open(config_path, "w") as f:
            f.write(yaml_content)

        original_cwd = _os.getcwd()
        env_key = "PAT2VECELERLASTICINDEXMAP"
        original_env = _os.environ.get(env_key)
        try:
            _os.chdir(tmp_path)
            _os.environ.pop(env_key, None)
            eim.refresh_index_mapping()
            assert (
                eim.get_default_index_mapping().get_index_for_method(
                    "get_appointments",
                )
                == "yaml_value"
            )

            _os.environ[env_key] = '{"get_appointments": "env_value"}'
            eim.refresh_index_mapping()
            assert (
                eim.get_default_index_mapping().get_index_for_method(
                    "get_appointments",
                )
                == "env_value"
            )
        finally:
            _os.chdir(original_cwd)
            if original_env is None:
                _os.environ.pop(env_key, None)
            else:
                _os.environ[env_key] = original_env
            eim.refresh_index_mapping()


class TestResolveAndCanonicalHelpers:
    """Tests for resolve_index_name / get_canonical_index_name / refresh."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._env_key = "PAT2VECELERLASTICINDEXMAP"
        self._file_key = "PAT2VEC_INDEX_MAPPINGS_FILE"
        self._saved = {k: os.environ.get(k) for k in (self._env_key, self._file_key)}
        os.environ.pop(self._env_key, None)
        os.environ.pop(self._file_key, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    def test_resolve_index_name_default(self):
        from pat2vec.util.elasticsearch_index_mapping import resolve_index_name

        assert resolve_index_name("get_current_pat_bloods") == "basic_observations"

    def test_resolve_index_name_uses_override(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ[self._env_key] = '{"get_current_pat_bloods": "my_bloods"}'
        eim.refresh_index_mapping()
        assert eim.resolve_index_name("get_current_pat_bloods") == "my_bloods"

    def test_resolve_index_name_empty_maps_to_fallback(self):
        from pat2vec.util.elasticsearch_index_mapping import resolve_index_name

        # get_deprivation_index maps to "" by default (no fixed index)
        assert (
            resolve_index_name("get_deprivation_index", fallback="ann_idx") == "ann_idx"
        )

    def test_resolve_index_name_unknown_method(self):
        from pat2vec.util.elasticsearch_index_mapping import resolve_index_name

        assert resolve_index_name("no_such_method", fallback="fb") == "fb"
        assert resolve_index_name("no_such_method") is None

    def test_canonical_index_name(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ[self._env_key] = '{"get_bed": "bed_alias"}'
        eim.refresh_index_mapping()
        assert eim.get_canonical_index_name("bed_alias") == "observations"
        assert eim.get_canonical_index_name("observations") == "observations"
        assert eim.get_canonical_index_name("totally_unknown") == "totally_unknown"
        assert eim.get_canonical_index_name("") == ""

    def test_refresh_picks_up_late_env_var(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        # Mapping already initialised in setup_method without env override
        assert eim._get_shared_mapping().get_index_for_method("get_demo") == (
            "epr_documents"
        )
        os.environ[self._env_key] = '{"get_demo": "late_alias"}'
        eim.refresh_index_mapping()
        assert eim._get_shared_mapping().get_index_for_method("get_demo") == (
            "late_alias"
        )

    def test_lazy_singleton_not_frozen_at_import(self):
        """Env var set after import must still be seen (no import-time freeze)."""
        from pat2vec.util import elasticsearch_index_mapping as eim

        eim._SHARED_MAPPING = None  # simulate fresh process state
        os.environ[self._env_key] = '{"get_demo": "fresh_alias"}'
        try:
            assert eim._get_shared_mapping().get_index_for_method("get_demo") == (
                "fresh_alias"
            )
        finally:
            os.environ.pop(self._env_key, None)
            eim.refresh_index_mapping()

    def test_env_var_mappings_file_used(self, tmp_path):
        from pat2vec.util import elasticsearch_index_mapping as eim

        yaml_path = tmp_path / "custom_mappings.yaml"
        yaml_path.write_text("get_appointments: from_custom_file\n")
        os.environ[self._file_key] = str(yaml_path)
        eim.refresh_index_mapping()
        assert (
            eim._get_shared_mapping().get_index_for_method("get_appointments")
            == "from_custom_file"
        )

    def test_missing_explicit_yaml_path_returns_none(self):
        from pat2vec.util.elasticsearch_index_mapping import (
            get_index_mapping_from_yaml,
        )

        result = get_index_mapping_from_yaml("/nonexistent/no_mappings.yaml")
        assert result is None


class TestYamlParserEdgeCases:
    """Parser edge cases for both PyYAML and fallback parsers."""

    def test_null_value_becomes_empty_string(self):
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        result = _parse_yaml_index_map("get_news:\n")
        assert result == {"get_news": ""}

    def test_nested_value_skipped(self):
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        result = _parse_yaml_index_map(
            "get_bed:\n  sub: bed_obs\nget_news: obs_news\n",
        )
        assert result == {"get_news": "obs_news"}

    def test_fallback_parser_inline_comments(self, monkeypatch):
        import builtins

        from pat2vec.util import elasticsearch_index_mapping as eim

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "yaml":
                msg = "no yaml"
                raise ImportError(msg)
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        content = (
            "get_appointments: pims_alias  # inline comment\n"
            'get_demo: "quoted_val" # trailing\n'
            "get_news:\n"
            'get_bed: "single"\n'
        )
        result = eim._parse_yaml_index_map(content)
        assert result["get_appointments"] == "pims_alias"
        assert result["get_demo"] == "quoted_val"
        assert result["get_news"] == ""
        assert result["get_bed"] == "single"

    def test_fallback_parser_nested_block_skipped(self, monkeypatch):
        import builtins

        from pat2vec.util import elasticsearch_index_mapping as eim

        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "yaml":
                msg = "no yaml"
                raise ImportError(msg)
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        content = "nested:\n  get_bed: bed_obs\ntop_key: top_val\n"
        result = eim._parse_yaml_index_map(content)
        assert "get_bed" not in result
        assert result.get("top_key") == "top_val"


class TestMappingKeyConsistency:
    """Map keys must match real public function names."""

    def test_epic_annotation_function_names_resolve(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        real_names = [
            "get_current_pat_epic_clinical_notes_annotations",
            "get_current_pat_epic_clinical_notes_appointments_annotations",
            "get_current_pat_epic_imaging_reports_annotations",
            "get_current_pat_epic_medical_history_annotations",
            "get_current_pat_epic_orders_annotations",
        ]
        for name in real_names:
            assert name in IndexMapping.DEFAULT_INDEX_MAP, name

    def test_deprecated_alias_keys_still_present(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        for name in [
            "get_epic_clinical_notes_annotations",
            "get_epic_clinical_notes_appointments_annotations",
            "get_epic_imaging_reports_annotations",
            "get_epic_medical_history_annotations",
        ]:
            assert name in IndexMapping.DEFAULT_INDEX_MAP, name

    def test_smoking_maps_to_observations(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        assert IndexMapping.DEFAULT_INDEX_MAP["get_smoking"] == "observations"


class TestGetMethodImplOverridePropagation:
    """Get methods must honour overrides, defaults, and explicit params."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._env_key = "PAT2VECELERLASTICINDEXMAP"
        self._file_key = "PAT2VEC_INDEX_MAPPINGS_FILE"
        self._saved = {k: os.environ.get(k) for k in (self._env_key, self._file_key)}
        os.environ.pop(self._env_key, None)
        os.environ.pop(self._file_key, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    @staticmethod
    def _make_capture_searcher(captured) -> Any:
        import pandas as pd

        def searcher(**kwargs):
            captured.update(kwargs)
            return pd.DataFrame({"client_idcode": []})

        return searcher

    def _call_search_bloods_data(self, captured, **kwargs):
        from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data

        search_bloods_data(
            cohort_searcher_with_terms_and_search=self._make_capture_searcher(
                captured,
            ),
            client_id_codes=["P1"],
            start_year=2020,
            start_month=1,
            start_day=1,
            end_year=2020,
            end_month=2,
            end_day=1,
            **kwargs,
        )

    def test_default_index_used_without_override(self):
        captured = {}
        self._call_search_bloods_data(captured)
        assert captured["index_name"] == "basic_observations"

    def test_override_propagates_to_get_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ[self._env_key] = '{"get_current_pat_bloods": "my_bloods_alias"}'
        eim.refresh_index_mapping()

        captured = {}
        self._call_search_bloods_data(captured)
        assert captured["index_name"] == "my_bloods_alias"

    def test_explicit_index_name_param_wins_over_mapping(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ[self._env_key] = '{"get_current_pat_bloods": "my_bloods_alias"}'
        eim.refresh_index_mapping()

        captured = {}
        self._call_search_bloods_data(captured, index_name="explicit_idx")
        assert captured["index_name"] == "explicit_idx"

    def test_refresh_reloads_yaml_file(self, tmp_path):
        from pat2vec.util import elasticsearch_index_mapping as eim

        yaml_path = tmp_path / "mappings.yaml"
        yaml_path.write_text("get_demo: first_alias\n")
        os.environ[self._file_key] = str(yaml_path)
        eim.refresh_index_mapping()
        assert eim.resolve_index_name("get_demo") == "first_alias"

        yaml_path.write_text("get_demo: second_alias\n")
        eim.refresh_index_mapping()
        assert eim.resolve_index_name("get_demo") == "second_alias"


class TestDeprecatedKeyForwarding:
    """Overrides under deprecated keys are forwarded to canonical keys."""

    def test_init_forwards_deprecated_key(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        caplog.set_level(logging.WARNING)
        mapping = IndexMapping(
            overrides={"get_epic_medical_history_annotations": "x"},
        )
        assert (
            mapping.get_index_for_method(
                "get_current_pat_epic_medical_history_annotations",
            )
            == "x"
        )
        assert any("deprecated" in r.getMessage() for r in caplog.records)

    def test_update_index_forwards_deprecated_key(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        caplog.set_level(logging.WARNING)
        mapping = IndexMapping()
        mapping.update_index("get_epic_medical_history_annotations", "x")
        assert (
            mapping.get_index_for_method(
                "get_current_pat_epic_medical_history_annotations",
            )
            == "x"
        )
        assert any("deprecated" in r.getMessage() for r in caplog.records)


class TestAliasKeyForwarding:
    """Overrides under alias keys are forwarded to canonical keys."""

    def test_init_forwards_alias_key(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping(overrides={"get_bed_features": "bed_alias"})
        assert mapping.get_index_for_method("get_bed") == "bed_alias"
        assert mapping.get_index_for_method("get_bed_features") == "bed_alias"

    def test_update_index_forwards_alias_key(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping()
        mapping.update_index("get_bed_features", "bed_alias")
        assert mapping.get_index_for_method("get_bed") == "bed_alias"

    def test_canonical_key_wins_over_alias_key(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping(
            overrides={"get_bed": "canon_value", "get_bed_features": "alias_value"},
        )
        assert mapping.get_index_for_method("get_bed") == "canon_value"

    def test_canonical_key_wins_over_deprecated_key(self):
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        mapping = IndexMapping(
            overrides={
                "get_current_pat_epic_medical_history_annotations": "canon_value",
                "get_epic_medical_history_annotations": "dep_value",
            },
        )
        assert (
            mapping.get_index_for_method(
                "get_current_pat_epic_medical_history_annotations",
            )
            == "canon_value"
        )


class TestLayeredConfigSources:
    """YAML file and env var layer per key."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._keys = (
            "PAT2VEC_ELASTIC_INDEX_MAP",
            "PAT2VECELERLASTICINDEXMAP",
            "PAT2VEC_INDEX_MAPPINGS_FILE",
        )
        self._saved = {k: os.environ.get(k) for k in self._keys}
        for k in self._keys:
            os.environ.pop(k, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    def test_env_over_yaml_per_key(self, tmp_path):
        from pat2vec.util import elasticsearch_index_mapping as eim

        yaml_path = tmp_path / "mappings.yaml"
        yaml_path.write_text("get_appointments: yaml_apps\nget_demo: yaml_demo\n")
        os.environ["PAT2VEC_INDEX_MAPPINGS_FILE"] = str(yaml_path)
        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = '{"get_appointments": "env_apps"}'
        eim.refresh_index_mapping()

        assert eim.resolve_index_name("get_appointments") == "env_apps"
        assert eim.resolve_index_name("get_demo") == "yaml_demo"
        # Untouched key keeps the built-in default.
        assert eim.resolve_index_name("get_current_pat_bloods") == (
            "basic_observations"
        )

    def test_explicit_yaml_path_argument(self, tmp_path):
        from pat2vec.util.elasticsearch_index_mapping import (
            get_default_index_mapping,
            refresh_index_mapping,
        )

        yaml_path = tmp_path / "explicit.yaml"
        yaml_path.write_text("get_demo: explicit_demo\n")

        mapping = get_default_index_mapping(yaml_path=str(yaml_path))
        assert mapping.get_index_for_method("get_demo") == "explicit_demo"

        refreshed = refresh_index_mapping(yaml_path=str(yaml_path))
        assert refreshed.get_index_for_method("get_demo") == "explicit_demo"


class TestParsingEdgeCases:
    """Env/YAML parsing edge cases."""

    def test_env_json_null_becomes_empty_string(self):
        from pat2vec.util.elasticsearch_index_mapping import _parse_env_index_map

        result = _parse_env_index_map('{"get_demo": null}')
        assert result == {"get_demo": ""}

    def test_yaml_booleans_become_lowercase_strings(self):
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        result = _parse_yaml_index_map(
            "get_a: yes\nget_b: no\nget_c: on\nget_d: off\n",
        )
        for value in result.values():
            assert isinstance(value, str)
            assert value in ("true", "false")
        assert result["get_a"] == "true"
        assert result["get_b"] == "false"

    def test_yaml_null_becomes_empty_string(self):
        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        result = _parse_yaml_index_map("get_demo:\nget_news: obs\n")
        assert result["get_demo"] == ""
        assert result["get_news"] == "obs"

    def test_malformed_yaml_returns_none_and_logs(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import _parse_yaml_index_map

        caplog.set_level(logging.ERROR)
        result = _parse_yaml_index_map("get_demo: [unclosed\n\tbroken: -\n")
        assert result is None
        assert any("Malformed YAML" in r.getMessage() for r in caplog.records)


class TestKeyValidationWarnings:
    """Unknown-key warnings and index-name validation."""

    def test_unknown_key_warns_with_suggestion(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        caplog.set_level(logging.WARNING)
        IndexMapping(overrides={"get_current_pat_blood": "x"})
        messages = [r.getMessage() for r in caplog.records]
        assert any(
            "not a known pat2vec get method key" in m for m in messages
        ), messages
        assert any(
            "Did you mean" in m and "get_current_pat_bloods" in m for m in messages
        )

    def test_wildcard_and_comma_no_warning(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        caplog.set_level(logging.WARNING)
        IndexMapping(overrides={"get_appointments": "pims_apps*", "get_demo": "a,b"})
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    def test_uppercase_value_warns(self, caplog):
        import logging

        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        caplog.set_level(logging.WARNING)
        IndexMapping(overrides={"get_demo": "BAD_INDEX"})
        assert any("uppercase" in r.getMessage() for r in caplog.records)


class TestCanonicalIndexNameAdvanced:
    """get_canonical_index_name regression cases."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._keys = (
            "PAT2VEC_ELASTIC_INDEX_MAP",
            "PAT2VECELERLASTICINDEXMAP",
            "PAT2VEC_INDEX_MAPPINGS_FILE",
        )
        self._saved = {k: os.environ.get(k) for k in self._keys}
        for k in self._keys:
            os.environ.pop(k, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    def test_canonical_name_passes_through_with_other_override(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = (
            '{"get_current_pat_bloods": "observations"}'
        )
        eim.refresh_index_mapping()
        assert eim.get_canonical_index_name("observations") == "observations"

    def test_override_alias_maps_to_method_default(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = '{"get_bed": "bed_alias"}'
        eim.refresh_index_mapping()
        assert eim.get_canonical_index_name("bed_alias") == "observations"

    def test_ambiguity_warning(self, caplog):
        import logging

        from pat2vec.util import elasticsearch_index_mapping as eim

        caplog.set_level(logging.WARNING)
        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = (
            '{"get_bed": "shared_alias", "get_current_pat_bloods": "shared_alias"}'
        )
        eim.refresh_index_mapping()
        assert eim.get_canonical_index_name("shared_alias") in (
            "observations",
            "basic_observations",
        )
        assert any("disambiguate" in r.getMessage() for r in caplog.records)


class TestSaveOverridesOnly:
    """save_index_mapping_to_config(overrides_only=True) writes only overrides."""

    def test_overrides_only(self, tmp_path):
        import json

        from pat2vec.util.elasticsearch_index_mapping import (
            IndexMapping,
            save_index_mapping_to_config,
        )

        mapping = IndexMapping(overrides={"get_demo": "demo_alias"})
        config_path = tmp_path / "out.json"
        save_index_mapping_to_config(mapping, str(config_path), overrides_only=True)
        with open(config_path) as f:
            payload = json.load(f)
        assert payload == {"get_demo": "demo_alias"}


class TestLegacyEnvVarName:
    """PAT2VECELERLASTICINDEXMAP still works; preferred name wins."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._keys = (
            "PAT2VEC_ELASTIC_INDEX_MAP",
            "PAT2VECELERLASTICINDEXMAP",
            "PAT2VEC_INDEX_MAPPINGS_FILE",
        )
        self._saved = {k: os.environ.get(k) for k in self._keys}
        for k in self._keys:
            os.environ.pop(k, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    def test_legacy_env_var_works_with_warning(self, caplog):
        import logging

        from pat2vec.util import elasticsearch_index_mapping as eim

        caplog.set_level(logging.WARNING)
        os.environ["PAT2VECELERLASTICINDEXMAP"] = '{"get_demo": "legacy_alias"}'
        eim.refresh_index_mapping()
        assert eim.resolve_index_name("get_demo") == "legacy_alias"
        assert any("deprecated" in r.getMessage() for r in caplog.records)

    def test_preferred_name_wins_when_both_set(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        os.environ["PAT2VECELERLASTICINDEXMAP"] = '{"get_demo": "legacy_alias"}'
        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = '{"get_demo": "new_alias"}'
        eim.refresh_index_mapping()
        assert eim.resolve_index_name("get_demo") == "new_alias"


class TestSentinelOverrideAllKeys:
    """Every non-empty default key can be overridden via env."""

    def setup_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        self._keys = (
            "PAT2VEC_ELASTIC_INDEX_MAP",
            "PAT2VECELERLASTICINDEXMAP",
            "PAT2VEC_INDEX_MAPPINGS_FILE",
        )
        self._saved = {k: os.environ.get(k) for k in self._keys}
        for k in self._keys:
            os.environ.pop(k, None)
        eim.refresh_index_mapping()

    def teardown_method(self):
        from pat2vec.util import elasticsearch_index_mapping as eim

        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        eim.refresh_index_mapping()

    def test_all_non_empty_keys_accept_sentinel(self):
        import json

        from pat2vec.util import elasticsearch_index_mapping as eim
        from pat2vec.util.elasticsearch_index_mapping import IndexMapping

        keys = [key for key, value in IndexMapping.DEFAULT_INDEX_MAP.items() if value]
        os.environ["PAT2VEC_ELASTIC_INDEX_MAP"] = json.dumps(
            dict.fromkeys(keys, "sentinel_alias"),
        )
        eim.refresh_index_mapping()
        for key in keys:
            assert eim.resolve_index_name(key) == "sentinel_alias", key
