# CHANGELOG

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased (dev branch) - Since v0.3.4

This document summarizes all changes made to the pat2vec repository since the last release (v0.3.4). The development branch (`dev`) contains unreleased features, fixes, and improvements that may be included in future releases.

### Added
- add centralized Elasticsearch index name configuration with YAML file, environment variable, and programmatic overrides (`b28be0e`)
- add index mapping resolution tests and guards against hardcoded index names (`9fae3ca`)
- improve test reliability and code formatting (`c28a5dc49`)
- add patient list validation and configurable output path (`d72d2ccb8`)
- add pat2vec table discovery helpers (`7c400e193`)
- add end-to-end patmaker notebook and test workflow example (`fe6a184ef`)
- add integration tests (`b8e1e2cf7`)
- add component validation tests (`294fa3a14`)
- add synthetic patient data generator (`098f05095`)
- add document classification benchmark utilities (`91bfbe2c4`)
- add pattern-based scoring methods for clinical document classification (`7aceb0b17`)
- improve LLM judge reliability and aggregation (`cee1a30f9`)
- add rule scoring engine and percentile-based threshold calculation (`f43e6a5eb`)
- add model versioning and query caching to SemanticSearch (`32379276b`)
- add Pat2VecProject.get_patient_list() method (`55adcc4a4`)
- update mocks for ollama health check endpoint (`32bdf0053`)
- configure offline HuggingFace mode and mock SentenceTransformer (`96143dd29`)
- add get_patient_list tests (`806c6a0c1`)
- add regression tests for duplicate batch initialization (`44f8a2359`)
- use INSERT OR IGNORE for idempotent batch initialization (`052f9adba`)
- add test for CSV mode anonymized column renaming (`16553a50e`)

### Changed
- enable SQLite WAL journal mode for the database engine (`d7ea672`)
- document user index override configuration for Elasticsearch indices (`33b471b`)
- rename `.env.example` to `env.example` (`0d6a7ed`)
- fix code snippet syntax errors in the CSV processor guide (`27360e2`)
- update URLs to GitHub Pages and add error reference docs (`416416d71`)
- update README with new configuration pattern (`abc6ebf6a`)
- update dependencies and CI cleanup for act runner (`ea4d9c16b`)
- add document classification quickstart and benchmark demos (`0ab021bd0`)
- update rule-based scoring documentation (`2aee20785`)
- clean up config example and installation guide (`4278446d6`)
- add mypy type checking configuration (`d10220333`)
- update documentation with benchmarking section (`57b52aabd`)
- add comprehensive documentation structure (`cb0d9e1c1`)

### Fixed
- correct env example key spelling and stale file reference (`66f4e23`)
- load `./env` in addition to the legacy `.env` file during installation (`f25ebab`)
- warn instead of fail when the credentials file is missing (`705278b`)
- validate credentials early and propagate `config_obj` to searchers (`47d9f8d`)
- validate model paths to prevent directory traversal (`4d254d984`)
- handle null/missing dates gracefully (`889273538`)
- handle empty dataframes by returning properly shaped arrays (`87c4ad1a8`)
- use mock model when PAT2VEC_SKIP_MODEL_CHECK is set (`8cc67f3f3`)
- handle NaN/None/NaT values for SQLite compatibility (`6dc51d22b`)
- configure Elasticsearch with security disabled and improve error messages (`8bd23ad18`)
- add CSV mode support for renaming anonymized columns (`a4af2f942`)

### Refactored
- resolve index names through the index mapping in get methods (`7851c18`)
- restructure credentials template with clear authentication options (`018e36a`)
- centralize URL updates and improve error message context (`2fe4bd8cc`)
- improve validation error messages with actionable guidance (`3d44e5710`)
- improve error handling for version compatibility (`708ab7c44`)
- remove redundant file deletion before write (`9c5691072`)
- use graceful file removal for database teardown (`5539477f1`)
- format code cells for consistency (`90367a0af`)
- fix Jupyter notebook code formatting (`2e3f9d9d4`)
- improve column handling and code clarity in core modules (`1c74d56e0`)
- add AUC import to evaluate module (`5411a374d`)
- integrate pattern scoring into classify_documents pipeline (`2905fc1b9`)
- expand rule scoring with pattern methods and column auto-detection (`3e6b026a7`)
- normalize scores and improve rule thresholding (`b26efa4ca`)
- clean up live_example_usage.ipynb configuration (`37f4a2523`)
- add local model check and mocking support (`ce945d2f1`)
- check local models before downloading in ChunkRetriever (`4567ffc3a`)
- add model version support to document type modules (`2b8dddd02`)
- deps: add rank-bm25 dependency for BM25 baseline calculation (`a5ec99705`)
- fix type annotation and add changelog generation (`b652f8c82`)
- simplify temp directory management for notebooks (`44f9874a9`)
- simplify model loading and HDBSCAN error handling (`a4fc7ae8a`)
- normalize similarity scores for confidence calculations (`ffddd69f3`)
- simplify anonymize_before_save configuration (`31b37c09e`)
- style(tests): auto-fix trailing comma linting issues (`ec7091aa1`)

### Removed
- None in this release cycle.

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
