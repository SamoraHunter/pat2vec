# CHANGELOG

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased (dev branch) - Since v0.3.4

This document summarizes all changes made to the pat2vec repository since the last release (v0.3.4). The development branch (`dev`) contains unreleased features, fixes, and improvements that may be included in future releases.

### Added

- Add anonymization configuration parameters for selective document table anonymization (`ad3a8e40b`)
- Integrate anonymization into annotation batch save workflow (`62ffbc59a`)
- Integrate anonymization into Elasticsearch data fetch operations (`8d91a8e02`)
- Support CSV mode for renaming anonymized columns in output files (`a4af2f942`)
- Add DummyDeIdAnonymizer class for testing workflows and improved production flow (`e03899585`)
- Add halt_if_production_credentials helper function to prevent accidental production operations during testing (`81412d55e`, `a15f29d0a`)
- Track patient processing state in database with new workflow status fields (`ae6f670b2`)
- Add progress bar support for annotation methods and fix save_annotations_to_db schema evolution (`9fca7196c`)
- Implement LLM-based document classification and semantic clustering methods (`d4cdbc94c`, `acd81b238`, `2d81151f2`)
- Add document type classification pipeline for automatic text categorization (`d2d8e407c`)
- Support PyPI mirror installation with improved dependency management (`67acd9ca2`)
- Validate DeIdModel file exists before processing raw documents (`96eb96162`)
- Add comprehensive SQL identifier validation to prevent injection attacks (`3e8454e27`)
- Implement selective document table anonymization via anonymize_before_save flag (`63bc5d516`)
- Add database storage support for patient processing state tracking (`ae6f670b2`)
- Add comprehensive documentation structure with updated guides and tutorials (`cb0d9e1c1`)
- Expose LLM clustering methods in public API with enhanced documentation (`2d81151f2`)

### Changed

- Promote column renaming log level from debug to info for better operational visibility (`21fb7e17d`)
- Update semantic search demo notebooks with outputs for better clarity (`3a84b7b4e`, `f79341697`)
- Use `Path.cwd()` instead of hardcoded `/workspaces/pat2vec` path in semantic search for better portability (`e59a6231b`)
- Update cache directory paths and model loading logic to be more robust (`522a33087`)
- Standardize datetime import alias across utility modules for consistency (`4484a06aa`)
- Use tmp_path_factory for temporary directory management in tests with improved cleanup (`4aabee07b`)
- Remove redundant results variable in pat2vec_get_methods module (`f62e636fc`)
- Optimize bulk patient state initialization with efficient database operations (`e22cac60e`)
- Standardize cohort profile export paths to use `/tmp` directory for test isolation (`98103f198`)
- Reorder sections in live_example_usage.ipynb to match current production workflow (`10e81a297`)
- Clarify notebook selection guidelines and testing vs production workflows in README (`38759ff3f`, `bdb3d5952`)
- Consolidate filter value handling and logging in main_pat2vec module (`34ddf37de`)
- Remove duplicate feature_list assignment in CLI module (`df962b5b1`)
- Improve error handling with detailed debugging information for MedCAT operations (`af3e230b7`, `d264150f0`)
- Simplify anonymize_before_save configuration across modules (`31b37c09e`)

### Fixed

- Address LLM classification index handling issues in clustering module (`aa5324c8a`)
- Handle missing Elasticsearch connection parameters during testing mode (`d0d6ec89b`)
- Fix flaky test skipped conditions in document discovery tests (`2fe86a98d`)
- Remove debug prints and fix test code for reliable CI/CD execution (`df2e9a5`, `d0d6ec89b`)
- Ensure FileNotFound error is properly caught during anonymization validation (`3e41f4b4a`)
- Fix CSV mode support in column renaming functionality with comprehensive tests (`16553a50e`, `a4af2f942`)
- Handle edge cases and annotation exclusion in raw document anonymization workflow (`7569a78b7`)

### Refactored

- Implement comprehensive text column definitions for document anonymization (`76253f257`)
- Extract text column mapping logic with improved code organization (`76253f257`)
- Add docstrings and helper functions to annotation methods in post_processing module (`d264150f0`)
- Standardize unit test infrastructure for clustering with comprehensive coverage (`cb494aa19`, `acd81b238`)
- Add LLM document classification tests and memory-efficient clustering validation (`acd81b238`, `b0ce6b37e`)
- Update formatting and configuration files to align with project style guide (`b0ce6b37e`, `ec7091aa1`)
- Streamline CLI argument parsing by removing duplicate assignments (`df962b5b1`)

### Removed

- Remove obsolete progress print statements from production code (`3d4b7e8`, `f14b9b9`)
- Delete legacy test artifacts and deprecated test files (`5e1c32b`, `d38224a`)

### Deprecated

- None in this release cycle.

### Security

---

## [0.3.4] - 2026-06-02

### Added

- **LLM Validation Notebooks**: Added example notebooks for LLM-based clinical annotation validation (`57f0170`, Samora Hunter, 2026-05-31)
- **Architecture Documentation**: Added architecture diagrams and documentation for LLM modules (`385f9a5`, Samora Hunter, 2026-05-31)

### Changed

- **Robust Data Handling**: Standardized on ISO8601 for robust timestamp parsing; implemented fixes to handle mixed timezone-aware and naive timestamps during data filtering (`4530680`, `552ebc7`, SamoraHunter, 2026-06-01)
- **Infrastructure Abstraction**: Removed hardcoded internal addresses and refactored setup logic to improve robustness across varying environments (`d8deaee`, Samora Hunter, 2026-06-01)

### Fixed

- **CI/CD Connectivity**: Robustified local-setup actions to better support corporate networks and Gitea mirrors (`611e2ad`, SamoraHunter, 2026-06-01)
- **Logging Improvements**: Updated validator documentation, added environment logging to notebook tests, removed deprecated notebook initialization content (`a0d9b81`, `b7545a4`, Samora Hunter, 2026-06-01)

### Refactored

- **Progress Bar Logging**: Improved progress bar logging and removed unused variables (`9d3ccf6`, Samora Hunter, 2026-05-21)
- **Standardized CI/CD**: Standardized CI/CD configurations and update distribution package management (`324094d`, SamoraHunter, 2026-06-01)

---

## [0.3.2] - 2026-05-08

### Added

- **Search Result Caching**: Implemented search result caching and project-folder awareness in search methods (`2a420af`, Samora Hunter, 2026-04-13)
- **Enhanced Gitea Synchronization**: Enhanced Gitea release synchronization robustness and configuration (`f89baa2`, SamoraHunter, 2026-04-15)

### Fixed

- **Bloods Output Path**: Fixed bloods output to save to `root_path/proj_name/` instead of `root_path/` (`96eadc2`, Samora Hunter, 2026-04-15)
- **Time Calculation Bug**: Improved robustness and fixed time calculation bug in `get_method_bloods` (`27798e4`, SamoraHunter, 2026-04-15)
- **Field List Formatting**: Improved patient existence check robustness and field list formatting (`3bac724`, Samora Hunter, 2026-04-14)

### Refactored

- **Optimized Annotation Pipeline**: Optimized annotation pipeline for large-scale cohort processing (`7bc3bdd`, SamoraHunter, 2026-04-29)
- **Post-processing Optimization**: Optimized post-processing and version bump to 0.3.1 (`a3c4e5b`, Samora Hunter, 2026-04-13)

### Packaging & Distribution

- **Package Data**: Included package data and fixed test file path resolution (`2a9a252`, SamoraHunter, 2026-05-08)
- **Documentation Updates**: Updated search guides and configuration examples (`0bace5f`, Samora Hunter, 2026-04-13)

---

## [0.3.1] - 2026-04-10

### CI/CD & Automation

- **Automated GitHub Releases**: Integrated `softprops/action-gh-release` to automatically create releases and attach build binaries (.whl and .tar.gz) upon tag push (`533bfdd`, Samora Hunter, 2026-04-10)
- **Artifact Persistence**: Added workflow steps to store distribution packages as GitHub Action artifacts (`81900ac`, SamoraHunter, 2026-04-10)
- **Formatting**: Added `black` to the build environment to ensure generated package metadata is consistently formatted

### Testing

- **Elasticsearch Testing Framework**: Added reference implementation for new Elasticsearch testing framework via `test_integration_elastic.py`

---

## [0.3.0] - 2026-04-10

### New Features

- **Integrated Elasticsearch Testing Framework**: Implemented comprehensive end-to-end integration testing using Dockerized Elasticsearch instances (`f3b4711`, Samora Hunter, 2026-04-07)
- **Automated Synthetic Data Seeding**: New utilities to seed test clusters with realistic, timestamped patient records and automated schema management via `elastic_schemas.json`
- **Testing Infrastructure**: Enhanced testing framework for robust development workflows (`96ddfab`, SamoraHunter, 2026-04-08)

### Improvements & Bug Fixes

- **Data Ingestion Safety**: Implemented safety guardrails to block accidental data ingestion into production hosts during testing (`c22e8fa`, Samora Hunter, 2026-04-08)
- **Standardized Date Formatting**: Optimized synthetic data generators to use strict ISO 8601 formatting for improved Elasticsearch dynamic mapping accuracy
- **Robustness**: Enhanced index bounds checking in `main_pat2vec` and improved sanitization logic for large patient cohorts (`deda277`, SamoraHunter, 2026-04-07)
- **CI/CD Optimization**: Full support for local runner environments (via `act`), including automated Docker configuration for notebook tests

### CI/CD Enhancements

- **Runner Detection**: Refactored runner detection and improved Docker setup (`90f7aef`, Samora Hunter, 2026-04-09)
- **PyPI Workflow**: Added PyPI publish workflow for package distribution
- **Test Hardening**: Hardened notebook tests and elasticsearch integration for self-hosted runners (`5216e58`, SamoraHunter, 2026-04-08)

---

## [0.2.0] - 2026-03-23

### Database Backend Implementation

This release introduces a robust database backend using SQLAlchemy, which replaces the legacy file-based system as the default storage mechanism.

### New Features

- **Database Support**: Added support for SQLite (default) and PostgreSQL. Defaults to a local `{project_name}.db` SQLite database if no connection string is provided. Supports in-memory SQLite for testing (`a1cb206`, SamoraHunter, 2026-03-20)
- **Schema Management**: Automatic table creation and schema updates for Raw Data, Annotations, and Features (using JSON serialization for sparse/high-dimensional data)
- **Migration Utility**: Added `pat2vec/util/migrate_to_db.py` to migrate existing file-based projects to the new database structure
- **CRUD Helpers**: Implemented comprehensive CRUD operations for database-backed workflows (`e9fc954`, SamoraHunter, 2026-03-20)
- **Patient Existence Validation**: Added patient existence validation and enhanced backend flexibility (`2d1e8da`, Samora Hunter, 2026-03-20)

### Configuration Changes

- Added `storage_backend` option to `config_class` (values: `'database'`, `'file'`)
- Added `db_connection_string` option to `config_class`

### Technical Improvements

- **Centralized Data Retrieval**: Implemented `get_df_from_db` and updated `retrieve_patient_data` to abstract data access (`7f28572`, Samora Hunter, 2026-03-20)
- **Unified Data Pipeline**: Integrated database backend into main pipeline with improved imports (`0971c8a`, SamoraHunter, 2026-03-20)
- **Post-processing Support**: Added database support to post-processing build methods and utilities (`cc10e57`, `ab5f863`, Samora Hunter, 2026-03-20)
- **Batch Operations**: Implemented batch operations for IPW builder and optimized concatenation (`88f68d8`, `dd42c2a`, SamoraHunter, 2026-03-20)
- **Annotation Support**: Added database support for annotations and refactored dataframe creation (`21375f2`, `1bbeb3c`, Samora Hunter, 2026-03-20)

### Testing

- **Integration Tests**: Added full flow integration tests for database backend (`1812b99`, `d246370`, SamoraHunter, 2026-03-20)
- **Unit Tests**: Implemented comprehensive unit tests for database backend operations (`06c62f3`, Samora Hunter, 2026-03-20)

### Examples & Documentation

- **Database Architecture Diagrams**: Added database architecture and schema diagrams (`3b2b844`, SamoraHunter, 2026-03-20)
- **Example Notebooks**: Updated example notebooks for database backend usage (`89d375f`, Samora Hunter, 2026-03-20)

### Bug Fixes

- **Schema Mismatch**: Fixed schema mismatch in clinical note splitter (`87b2924`, SamoraHunter, 2026-03-21)
- **Import Issues**: Resolved duplicate imports in `__init__.py` generation and linter errors (`7444875`, Samora Hunter, 2026-03-13)

### CI/CD & Maintenance

- **Python Download Robustness**: Made Python download robust to missing certificates (`d0d9c96`, SamoraHunter, 2026-03-15)
- **CI Refactoring**: Improved workflow environment detection and reliability (`a969911`, `d0d9c96`, Samora Hunter, 2026-03-15)

---

## [0.1.1] - 2025-09-22

### Initial Release (with fixes and improvements through v0.1.x)

This is the earliest tagged release in the repository. The following changes have been incorporated into subsequent releases:

### Core Features (incorporated from early development)

- **Cohort extraction with search functions**
- **Feature engineering pipeline for medical data**
- **Local runner support via `act`**
- **Documentation workflow migration to GitHub Pages**

### Bug Fixes & Maintenance

- **Trailing whitespace fixes** (`e9aceb0`, SamoraHunter, 2025-09-30)
- **Artifact upload improvements for various runner environments** (`27d3aab`, `ccc1666`, Samora Hunter, 2025-09-30)

---

### Legend

| Type | Description |
|------|-------------|
| Added | New features or functionality added |
| Changed | Changes in existing functionality |
| Fixed | Bug fixes |
| Refactored | Code restructuring without functional changes |
| Removed | Deprecated features or code removed |
| Deprecated | Features marked for future removal |
| Security | Security-related improvements |

### Contributors

- Samora Hunter
- SamoraHunter (git commits prior to 2026-03-20)

(End of file - total 275 lines)
