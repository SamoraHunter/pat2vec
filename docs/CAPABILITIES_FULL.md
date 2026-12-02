# pat2vec Capabilities Documentation

Auto-generated from code using `scripts/generate_capabilities_index.py`.

## BUILD Methods

### `build_classification_view`

Build a classification view from each document.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(df: pd.DataFrame, text_col: str='body_analysed', desc_col: str='document_description', head_tokens: int=512, tail_tokens: int=128)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_ipw_dataframe`

Builds a DataFrame of Individual Patient Window (IPW) records.

- **Module**: `pat2vec.util.post_processing_build_ipw_dataframe`
- **Signature**: `(annot_filter_arguments: dict[str, Any] | None=None, filter_codes: list[int] | None=None, config_obj: Any | None=None, mode: str='earliest', include_mct: bool=True, include_textual_obs: bool=True, include_epic_clinical_notes: bool=True, include_epic_clinical_notes_appointments: bool=True, include_epic_imaging_reports: bool=True, include_epic_medical_history: bool=True, custom_pat_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_annots_simple`

Build merged annotation dataframe from EPR and MCT sources.

- **Module**: `pat2vec.util.simplified_api.data_sources`
- **Signature**: `(db_path: str, proj_name: str='project', overwrite: bool=False, deduplicate: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_bloods`

Builds a merged CSV file of bloods data from patient batch files or database.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_bloods_simple`

Build merged bloods dataframe from all patients in database.

- **Module**: `pat2vec.util.simplified_api.data_sources`
- **Signature**: `(db_path: str, proj_name: str='project', overwrite: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_docs_simple`

Build merged document dataframe from EPR and MCT sources.

- **Module**: `pat2vec.util.simplified_api.data_sources`
- **Signature**: `(db_path: str, proj_name: str='project', overwrite: bool=False, chunk_size: int=1, deduplicate: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_epr_mct_annot_df`

Builds a merged DataFrame of annotations.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, deduplicate: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_merged_epr_mct_doc_df`

Builds a merged CSV of documents from EPR and MCT sources (file or DB).

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1, deduplicate: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_pat2vec_retrieval_pipeline`

Build complete retrieval pipeline from pat2vec merged batch data.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.integration`
- **Signature**: `(csv_path: str | Path, model_name: str='all-MiniLM-L6-v2', training_csv_path: str | Path | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_patient_dict`

Builds a dictionary mapping patient IDs to (start, end) datetime tuples.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(dataframe: pd.DataFrame, patient_id_column: str, start_column: str, end_column: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `build_search_string`



- **Module**: `pat2vec.util.shared_search_impl`
- **Signature**: `(time_field, start_year, start_month, start_day, end_year, end_month, end_day, additional_custom_search_string=None, search_filter_term=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

## CALCULATE Methods

### `calculate_age_append`

Calculates the age of clients and appends it as a new column.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_blood_features`

Calculate statistical features from blood test data.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bloods`
- **Signature**: `(blood_sample: pd.DataFrame | None=None, negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_bmi_features`

Calculate simple summary features from BMI, weight or height values.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bmi`
- **Signature**: `(bmi_sample: pd.DataFrame, term_prefix: str='bmi', negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_core_o2_features`

Calculates O2 saturation features from CORE_SpO2 observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core02`
- **Signature**: `(group_df: pd.DataFrame, reference_date: pd.Timestamp)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_core_resus_features`

Calculates resuscitation status features from observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core_resus`
- **Signature**: `(features_data: pd.DataFrame, term_prefix: str='core_resus_status', negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_covid_features`

Generates a binary feature for COVID-19 test results.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_covid`
- **Signature**: `(features_data: pd.DataFrame, current_pat_client_id_code: str, negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_drug_features`

Calculates drug features for each order type based on config flags.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(order_name_df_dict: dict[str, pd.DataFrame], order_name_list: list[str], drugs_arg_dict: dict, batch_mode: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_height_features`

Calculate statistical features from height observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_height`
- **Signature**: `(height_sample: pd.DataFrame | None=None, term_prefix: str='height', negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_hospital_site_features`

Generate binary hospital site features from observation values.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_hosp_site`
- **Signature**: `(features_data: pd.DataFrame, current_pat_client_id_code: str, negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_interval`

Calculates how many 'interval_delta' chunks fit inside 'total_delta'.

- **Module**: `pat2vec.util.calculate_interval`
- **Signature**: `(start_date: datetime, total_delta: relativedelta, interval_delta: relativedelta)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_length_of_stay`

Calculates realistic length of stay based on clinical factors.

- **Module**: `pat2vec.util.dummy_data_generation.epic.encounters`
- **Signature**: `(admission_type: str, patient_age: int, department: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_pretty_name_count_features`

Calculates count-based features from the 'pretty_name' column.

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(df_copy: pd.DataFrame, suffix: str='epr', patient_id: str | None=None, expected_names: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_regex_statistics`

Computes per-patient statistics from document-level regex counts.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, patient_id_column: str, pattern_columns: list[str], timestamp_column: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_smoking_features`

Generates binary smoking status flags from observation values.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_smoking`
- **Signature**: `(features_data: pd.DataFrame, current_pat_client_id_code: str, negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_vte_features`

Generates numeric summary features from VTE observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_vte_status`
- **Signature**: `(features_data: pd.DataFrame, current_pat_client_id_code: str, negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calculate_weight_features`

Calculate statistical features from weight observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_weight`
- **Signature**: `(weight_sample: pd.DataFrame | None=None, term_prefix: str='weight', negate_biochem: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

## CLASS Methods

### `AnomalyDetector`

Detect anomalies in patient feature matrices.

- **Module**: `pat2vec.util.analysis`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BackendConfig`

Storage backend configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BaseDataLoader`

Base class for database loaders.

- **Module**: `pat2vec.joint_distribution_generator.database.base_loader`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BatchConfig`

Configuration for a single data type batch processing operation.

- **Module**: `pat2vec.patvec_get_batch_methods.get_prefetch_batches`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BatchProfileResult`

Profile result for batch operations with per-patient metrics.

- **Module**: `pat2vec.performance.profiler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BatchProgressManager`

Rich-based progress manager for batch patient processing.

- **Module**: `pat2vec.util.methods_get`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `BenchmarkMetrics`

Compute benchmark metrics comparing cluster labels to ground truth.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.benchmarking`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ChunkRetriever`

Retrieve relevant chunks from long documents using semantic search.

- **Module**: `pat2vec.pat2vec_chunk_retrieval.chunk_retrieval`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CircuitBreaker`

Circuit breaker pattern implementation for resilience.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ClinicalBERTModelLoader`

ClinicalBERT-based model loader with ModelLoader-compatible interface.

- **Module**: `pat2vec.pat2vec_semantic.util.clinicalbert_integration`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ClinicalNotesConfig`

Clinical notes processing configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `Clusterer`

Cluster documents using K-Means or HDBSCAN algorithms.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.clustering`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CogStack`



- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CohortProfile`

Generate comprehensive cohort profile statistics.

- **Module**: `pat2vec.util.analysis`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ColumnAnonymizer`

Provides deterministic pseudonymisation of DataFrame column values using a keyed hash.

- **Module**: `pat2vec.util.anonymize_column`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CompactJsonFormatter`

JSON formatter for machine parsing and log aggregation.

- **Module**: `pat2vec.util.logging`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ConceptIndex`

Index of MEDCAT concepts with support for hierarchy expansion and meta-filtering.

- **Module**: `pat2vec.pat2vec_semantic.searching.concept_index`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `Config`

Configuration class for document labelling system.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ConfigSchema`

Main pat2vec configuration schema.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ConfigValidationError`

Raised when configuration validation fails.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ContextFilter`

Add structured context to log records.

- **Module**: `pat2vec.util.logging`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CopulasSynthesizer`

Copula-based synthesizer.

- **Module**: `pat2vec.joint_distribution_generator.sdvsynthesizers.copulas_synthesizer`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CopulasSynthesizer`

Copula-based synthesizer for multi-table data.

- **Module**: `pat2vec.joint_distribution_generator.sdvsynthesizers.sdv_interface`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CorrelationAnalyzer`

Analyzes correlations between different observation types and time patterns.

- **Module**: `pat2vec.joint_distribution_generator.statistical_analysis.correlation_analyzer`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `CsvProfiler`

A class to encapsulate functionality for profiling CSV files.

- **Module**: `pat2vec.util.evaluation_methods`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DataNotAvailableError`

Raised when requested data is not available.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DataQualityChecker`

Check data quality metrics for patient feature matrices.

- **Module**: `pat2vec.util.analysis`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DatabaseConfig`

Configuration for database connections and schema definitions.

- **Module**: `pat2vec.joint_distribution_generator.data_models.database`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DatabaseError`

Raised when database operations fail.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DatabaseHealthChecker`

Database connectivity and health checker.

- **Module**: `pat2vec.util.health_check`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DatabaseType`

Types of databases supported by the generator.

- **Module**: `pat2vec.joint_distribution_generator.data_models.database`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DeIdAnonymizer`

A class for anonymizing clinical text using MedCAT's DeIdModel.

- **Module**: `pat2vec.util.anonymisation_deid_documents`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DeduplicationManager`

Manage template deduplication and propagation.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DenseEmbedder`

Dense document embedder using sentence-transformers.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DeploymentMode`

Simplified deployment modes.

- **Module**: `pat2vec.util.config_enums`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DistributionFitter`

Fits various probability distributions to data and selects the best fit.

- **Module**: `pat2vec.joint_distribution_generator.statistical_analysis.distribution_fitter`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DistributionSampler`

Samples values from learned marginal and joint distributions.

- **Module**: `pat2vec.joint_distribution_generator.sampling.distribution_sampler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DistributionValidator`

Validates that generated data matches learned distributions.

- **Module**: `pat2vec.joint_distribution_generator.validation.validator`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocLabeler`

Complete pipeline: clustering -> LLM labeling -> benchmarking.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.pipeline`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocTypeQuery`

A document type query definition for classification.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentChunker`

Chunks long documents into overlapping segments for classification.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.document_chunker`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentClassifier`

Classify documents into predefined categories using embeddings.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_classification`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentClusterer`

Discover document clusters/families using sentence-transformers embeddings.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_discovery`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentIndexer`

Indexes documents with embeddings for semantic search.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.indexer`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentRetrievalTrainer`

Fine-tunes embedding models for document retrieval.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.training_pipeline`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentSearcher`

Simplified API for document type discovery and semantic search.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_searcher`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DocumentSimilarity`

Compute pairwise document similarities using sentence-transformers embeddings.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_similarity`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `DummyDeIdAnonymizer`

A dummy anonymizer for testing when MedCAT is not available.

- **Module**: `pat2vec.util.anonymise_raw_docs`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ElasticContainer`

Manages a transient Elasticsearch Docker container for testing.

- **Module**: `pat2vec.util.docker_elastic`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ElasticsearchConfig`

Elasticsearch-specific configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ElasticsearchError`

Raised when Elasticsearch operations fail.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ElasticsearchHealthChecker`

Elasticsearch connectivity and health checker.

- **Module**: `pat2vec.util.health_check`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `EmbeddingCache`

Deprecated: kept for backward compatibility during transition.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `EmbeddingCache`

Thread-safe cache for computed document embeddings.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `EpicDataLoader`

Database loader for Epic system SQLite databases.

- **Module**: `pat2vec.joint_distribution_generator.database.epic_loader`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ErrorCategory`

Categories of errors for structured error handling.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `EthnicityAbstractor`



- **Module**: `pat2vec.util.ethnicity_abstractor`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ExternalServiceError`

Raised when external service calls fail.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `FailedPatientRecord`

Record of a failed patient processing attempt.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `FailedPatientsLogger`

Logger for tracking failed patient processing attempts.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `FeatureOptions`

Feature extraction options.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `FeatureSelector`

Feature selection based on variance and correlation.

- **Module**: `pat2vec.util.analysis`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HardNegativeSampler`

Samples hard negatives for contrastive learning.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.negative_sampler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HealthCheckManager`

Manages health checks for all services.

- **Module**: `pat2vec.util.health_check`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HealthCheckResult`

Health check result with detailed status information.

- **Module**: `pat2vec.util.health_check`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HealthStatus`

Health status codes following RFC 9457 problem details.

- **Module**: `pat2vec.util.health_check`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HumanReadableFormatter`

Human-readable log formatter with context.

- **Module**: `pat2vec.util.logging`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HybridRanking`

Combine keyword, semantic, and concept scores into unified hybrid score.

- **Module**: `pat2vec.pat2vec_semantic.searching.hybrid_ranking`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `HybridSearch`

Combine keyword, semantic, and MEDCAT concept searches with configurable weights.

- **Module**: `pat2vec.pat2vec_semantic.searching.hybrid_search`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `IndexConfig`

Configuration for a single Elasticsearch index.

- **Module**: `pat2vec.util.elasticsearch_index_config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `IndexingConfig`

Configuration for document indexing.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `JointDistributionGenerator`

Main generator class for synthetic patient data.

- **Module**: `pat2vec.joint_distribution_generator.generators.main_generator`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `JointSampler`

Generates synthetic patient data following learned joint distributions.

- **Module**: `pat2vec.joint_distribution_generator.sampling.joint_sampler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LLMJudge`

Local LLM judge for document classification.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rerank`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LLMLabeler`

Label clusters using LLM with configurable sampling.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.llm_labeler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LabelRegistry`

Manages a collection of document classification labels.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_registry`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LegacyDataLoader`

Database loader for legacy Elasticsearch-based SQLite databases.

- **Module**: `pat2vec.joint_distribution_generator.database.legacy_loader`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LocalKeywordSearch`

Local BM25 keyword search without Elasticsearch dependency.

- **Module**: `pat2vec.pat2vec_semantic.searching.keyword_search`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `LogRotationConfig`

Log rotation configuration for production-grade log management.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `MarginalDistributionAnalyzer`

Analyzes marginal distributions of values across different observation types.

- **Module**: `pat2vec.joint_distribution_generator.statistical_analysis.marginal_distributions`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `MedCATConfig`

MedCAT NLP configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `MigrationManager`

Manages database schema migrations for pat2vec.

- **Module**: `pat2vec.util.database_migrations`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ModelLoader`

Loads and manages embedding models with version tracking.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.model_loader`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ModernBertClassifier`

Wrapper for ModernBERT zero-shot classification pipeline.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.zero_shot`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ModernBertService`

High-level service for document classification.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.service`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `NLIFineTuner`

Fine-tunes ModernBERT for NLI-based document classification.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.trainer`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `NVIDatasetLoader`

Loads and prepares NLI-style training datasets.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.dataset_loader`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `NegationConfig`

Negation configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `OperationalConfig`

Operational flags and settings.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PAT2VECCUSTOMERROR`

Base class for all pat2vec custom exceptions.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PandasFilterAccessor`

DataFrame accessor for pat2vec filtering operations.

- **Module**: `pat2vec.pat2vec_semantic.searching.filters`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `Pat2VecProject`

High-level interface for loading existing pat2vec projects.

- **Module**: `pat2vec.util.simplified_api.pat2vec_project`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `Pat2VecTimeoutError`

Raised when operations exceed time limits.

- **Module**: `pat2vec.util.error_handling`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PathConfig`

Path-related configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PathsClass`

Manages the creation and organization of directory paths for the pipeline.

- **Module**: `pat2vec.util.current_pat_batch_path_methods`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PatientAggregator`

Advanced patient aggregation with cohort analytics.

- **Module**: `pat2vec.pat2vec_patients.patient_aggregation`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PatientConfig`

Patient cohort configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PatientData`

Container for all records belonging to a single patient.

- **Module**: `pat2vec.joint_distribution_generator.data_models.patient_data`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PatientRecord`

Represents a single clinical record for a patient.

- **Module**: `pat2vec.joint_distribution_generator.data_models.patient_data`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PatientTimelineAnalyzer`

Analyzes patient timelines to learn temporal patterns.

- **Module**: `pat2vec.joint_distribution_generator.temporal_analysis.patient_timeline`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `PerformanceProfiler`

Performance profiler for pat2vec workflows.

- **Module**: `pat2vec.performance.profiler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ProcessingConfig`

Processing control configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ProfileResult`

Result of a performance profile run.

- **Module**: `pat2vec.performance.profiler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ProgressBarPhase`

Progress bar phase definitions that provide clear state tracking.

- **Module**: `pat2vec.util.methods_get`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `QueryMatcher`

Match documents to clusters using LLM query-based classification.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.query_matcher`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `QueryTemplateBuilder`

Build semantic search queries from natural language descriptions.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_searcher`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ReciprocalRankFusion`

Standalone RRF implementation for advanced use cases.

- **Module**: `pat2vec.pat2vec_semantic.searching.hybrid_ranking`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `RegexPatternCache`

Caches compiled regex patterns per data type.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `RetrievalConfig`

Configuration for document retrieval operations.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `RetrievalEvaluator`

Evaluates document retrieval quality.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.evaluation`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `RetryConfig`

Retry configuration for external services.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SDVSynthesizer`

Wrapper for SDV synthesizers.

- **Module**: `pat2vec.joint_distribution_generator.sdvsynthesizers.sdv_interface`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SearchMethodConfig`

Configuration for a single search method.

- **Module**: `pat2vec.util.get_method_param_config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SearchMethodMixin`

Mixin class providing common search method functionality.

- **Module**: `pat2vec.util.search_method_mixin`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SectionMatchResult`

Result of section matching for a single document.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SemanticRetriever`

Retrieves semantically similar documents for user queries.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.retriever`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SemanticSearch`

Semantic search using sentence-transformers embeddings with caching.

- **Module**: `pat2vec.pat2vec_semantic.searching.semantic_search`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `StorageBackend`

Storage backend options.

- **Module**: `pat2vec.util.config_enums`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `StructuredLogger`

Wrapper around structured logging with automatic context management.

- **Module**: `pat2vec.util.logging`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `SyntheticTimelineGenerator`

Generates synthetic patient timelines with realistic temporal patterns.

- **Module**: `pat2vec.joint_distribution_generator.temporal_analysis.synthetic_timeline`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TVAESynthesizer`

Transformer-based variational autoencoder synthesizer.

- **Module**: `pat2vec.joint_distribution_generator.sdvsynthesizers.sdv_interface`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TemporalConsistencyChecker`

Validate temporal structure of longitudinal feature data.

- **Module**: `pat2vec.util.analysis`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TemporalDependencyAnalyzer`

Analyzes temporal dependencies between different event types.

- **Module**: `pat2vec.joint_distribution_generator.temporal_analysis.temporal_dependencies`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TemporalSynthesizer`

Time-aware transformer synthesizer using SDV's time series capabilities.

- **Module**: `pat2vec.joint_distribution_generator.sdvsynthesizers.sdv_interface`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeFieldConfig`

Time field configuration for various data sources.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeResult`

Simple timing result.

- **Module**: `pat2vec.performance.profiler`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeSeriesFeatureResult`

Result of a time series feature engineering operation.

- **Module**: `pat2vec.util.time_series`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeSeriesFeatures`

Time series feature engineering for pat2vec.

- **Module**: `pat2vec.util.time_series`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeWindowConfig`

Time window configuration.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TimeoutConfig`

Timeout configuration per operation type.

- **Module**: `pat2vec.util.config_schema`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `TrainingConfig`

Configuration for embedding model training.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `config_class`

Configuration object for the pat2vec feature extraction pipeline.

- **Module**: `pat2vec.util.config_pat2vec`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dummy_CAT`

A dummy MedCAT-like object for testing.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dummy_CAT`

A dummy MedCAT class for testing purposes.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`

The main orchestrator for the pat2vec feature extraction pipeline.

- **Module**: `pat2vec.main_pat2vec`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

## GET Methods

### `get_all_feature_types`

Get list of all feature types being tracked.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_features`

Retrieves all patient features from the configured backend.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_features_simple`

Retrieve all patient feature vectors from the database.

- **Module**: `pat2vec.util.simplified_api.build_methods`
- **Signature**: `(db_path: str, proj_name: str='project', table_name: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_fields_for_method`

Retrieves all available fields from the Elasticsearch index

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(method_name: str, cs: Optional['CogStack']=None, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_index_configs`

Get all Elasticsearch index configurations for pat2vec get methods.

- **Module**: `pat2vec.util.elasticsearch_index_config`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_method_configs`

Retrieves all method configurations.

- **Module**: `pat2vec.util.get_method_param_config`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_method_default_fields`

Retrieves a dictionary of all `get` methods and their default fields.

- **Module**: `pat2vec.util.get_method_default_fields_map`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_method_indices`

Retrieves a dictionary of all `get` methods and their default indices.

- **Module**: `pat2vec.util.get_method_index_map`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_patient_list`

Retrieves a list of all patient IDs based on the provided configuration.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_patients_list`

Extracts and prepares the final list of all patient IDs for the pipeline.

- **Module**: `pat2vec.pat2vec_pat_list.get_patient_treatment_list`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_standard_queries`

Get all registered standard queries.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_all_target_annots`

Retrieves and filters target annotations for a list of patients.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(all_pat_list: list[str], n_lists: list[list[int]], config_obj: Any | None=None, annot_filter_arguments: dict[str, Any] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_annotations_by_cui`

Retrieves annotations filtered by CUI codes without loading full merged data into RAM.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, cui_list: list[str] | list[int], overwrite: bool=False, debug: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_annots_joined_to_docs`

Builds and merges document and annotation dataframes, then joins them.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(config_obj: Any, pat2vec_obj: Any, nrows: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_api_key_from_file`

Read API key from a simple text file containing only the API key.

- **Module**: `pat2vec.util.credentials`
- **Signature**: `(api_key_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_appointments`

Retrieves pims_apps features for a given patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_appointments`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj=None, cohort_searcher_with_terms_and_search=None)`
- **Elasticsearch Index**: `pims_apps*`
- **Time Field**: `AppointmentDateTime`

### `get_appointments_features`

Wrapper function for get_appointments.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_appointments`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None)`
- **Elasticsearch Index**: `pims_apps*`
- **Time Field**: `AppointmentDateTime`

### `get_ascribe_translog`

Retrieves ascribe_translog features for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_ascribe_translog`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_bed`

Retrieves CORE_BedNumber3 features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bed`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_bed_features`

Wrapper around `get_bed`, kept for callers that use this name.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bed`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_bmi_features`

Retrieves BMI, height and weight features for a patient in a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bmi`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_by_category`



- **Module**: `pat2vec.capabilities`
- **Signature**: `(category: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_by_index`



- **Module**: `pat2vec.capabilities`
- **Signature**: `(index_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_cat`

Loads and returns a MedCAT model instance based on configuration.

- **Module**: `pat2vec.util.methods_get_medcat`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_cluster_breakdown`

Get detailed breakdown for a clustering method.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_cluster_breakdown`

Get detailed breakdown for a clustering method.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_cluster_descriptions`

Generate descriptive names for clusters based on query matching.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_cluster_descriptions`

Generate descriptive names for clusters based on query matching.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_config_for_db`

Create minimal config object for database backend using just a db path.

- **Module**: `pat2vec.util.simplified_api.database`
- **Signature**: `(db_path: str, proj_name: str='project', root_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_core_02`

Retrieves CORE_SpO2 features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core02`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_core_resus`

Retrieves CORE_RESUS_STATUS features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core_resus`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_covid`

Retrieves COVID-19 test features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_covid`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any | None=None)`
- **Elasticsearch Index**: `basic_observations`
- **Time Field**: `None`

### `get_current_pat_annotations`

Retrieves count features from a patient's EPR document annotations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_pat_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, batch_epr_docs_annotations: pd.DataFrame | None, config_obj: Any=None, t: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, cat: Any=None)`
- **Elasticsearch Index**: `epr_documents`
- **Time Field**: `None`

### `get_current_pat_annotations_features`

Wrapper around `get_current_pat_annotations` that takes the batch as `pat_batch`.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_pat_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `epr_documents`
- **Time Field**: `None`

### `get_current_pat_annotations_mrc_cs`

Retrieves count features from a patient's MRC document annotations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_current_pat_annotations_mrc_cs`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, batch_mct_docs_annotations: pd.DataFrame | None, config_obj: Any=None, t: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, cat: Any=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_current_pat_bloods`

Retrieves and engineers features from blood test data for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bloods`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any | None=None)`
- **Elasticsearch Index**: `basic_observations`
- **Time Field**: `basicobs_entered`

### `get_current_pat_demographics`

Retrieves demographics features for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demo`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_diagnostics`

Retrieves diagnostic order features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_diagnostics`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any=None)`
- **Elasticsearch Index**: `order`
- **Time Field**: `order_createdwhen`

### `get_current_pat_drugs`

Retrieves drug/medication features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: object | None=None)`
- **Elasticsearch Index**: `order`
- **Time Field**: `order_createdwhen`

### `get_current_pat_epic_clinical_notes_annotations`

Retrieves and processes Epic clinical notes annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, epic_clinical_notes_annotations: pd.DataFrame | None=None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable | None=None, cat: object | None=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_epic_clinical_notes_appointments_annotations`

Retrieves and processes Epic clinical notes appointments annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_appointments_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, epic_clinical_notes_appointments_annotations: pd.DataFrame | None=None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable | None=None, cat: object | None=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_epic_imaging_reports_annotations`

Retrieves and processes Epic imaging reports annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_imaging_reports_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, epic_imaging_reports_annotations: pd.DataFrame | None=None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable | None=None, cat: object | None=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_epic_medical_history_annotations`

Retrieves and processes Epic medical history annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_medical_history_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, epic_medical_history_annotations: pd.DataFrame | None=None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable | None=None, cat: object | None=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_epic_orders_annotations`

Retrieves and processes Epic order annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_orders_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], epic_orders_annotations: pd.DataFrame | None=None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, cat: object | None=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `epic_orders`
- **Time Field**: `None`

### `get_current_pat_height`

Retrieves height-related features for a patient within a specified date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_height`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[int, int, int] | tuple[int, int, int, int, int, int], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Any | None=None, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_obs`

Extracts features for one observation type from a patient's observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_obs`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: DateRange, pat_batch: pd.DataFrame, search_term: str, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_problem_list`

Extracts features for the patient's problem list.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_problem_list`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[Any, Any], pat_batch: pd.DataFrame, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_current_pat_report_annotations`

Retrieves and processes report annotations for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_report_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, report_annotations: pd.DataFrame | None, config_obj: object | None=None, t: object | None=None, cohort_searcher_with_terms_and_search: Callable | None=None, cat: object | None=None)`
- **Elasticsearch Index**: `reports`
- **Time Field**: `None`

### `get_current_pat_smoking`

Retrieves CORE_SmokingStatus features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_smoking`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_current_pat_textual_obs_annotations`

Retrieves count features from a patient's textual observation annotations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_textual_obs_annotations`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, textual_obs_annotations: pd.DataFrame | None=None, config_obj: Any=None, t: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, cat: Any=None, pat_batch: pd.DataFrame | None=None)`
- **Elasticsearch Index**: `basic_observations`
- **Time Field**: `None`

### `get_current_pat_weight`

Retrieves weight-related features for a patient within a specified date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_weight`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_default_fields_for_method`

Retrieves the default list of fields for a given `get` method.

- **Module**: `pat2vec.util.get_method_default_fields_map`
- **Signature**: `(method_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_default_model_name`

Get default embedding model name for document retrieval.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.model_loader`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_demo`

Retrieves demographic features for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demographics`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `epr_documents`
- **Time Field**: `None`

### `get_demographics3`

Gets demographics features for a list of patients in one search.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demo`
- **Signature**: `(patlist: list[str], target_date_range: tuple, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None, config_obj: Any=None)`
- **Elasticsearch Index**: `epr_documents`
- **Time Field**: `None`

### `get_demographics3_batch`

Retrieves the latest demographic record for each patient in a window.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demographics`
- **Signature**: `(patlist: list[str], target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_demographics_data`

Retrieves and processes demographics data for a list of patients.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demo`
- **Signature**: `(pat2vec_obj: Any, pat_list: list[str], cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_description_column`

Get the appropriate description column name based on available columns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_device`

Detect available computation device.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_df_from_db`

Generic helper to retrieve a DataFrame from the database backend.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(config_obj: Any, schema: str, table: str, patient_ids: list[str] | None=None, patient_id_column: str='client_idcode', columns: list[str] | None=None, warn_on_missing: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_df_from_db_with_temporal_filter`

Retrieves DataFrame from database with optional temporal filtering.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(config_obj: Any, schema: str, table: str, patient_ids: list[str] | None=None, time_column: str='updatetime', start_date: Any | None=None, end_date: Any | None=None, patient_id_column: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_docs_for_annotations`

Retrieves documents corresponding to annotation document_guid fields.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, annotations_df: pd.DataFrame, overwrite: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_drug_features`

Retrieves drug-related features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[int, int, int, int, int, int], pat_batch: pd.DataFrame, config_obj=None, cohort_searcher_with_terms_and_search=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_empty_date_vector`

Creates an empty DataFrame with one-hot encoded date columns.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_epic_clinical_notes`

Retrieves epic_clinical_notes features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `epic_clinical_notes`
- **Time Field**: `None`

### `get_epic_clinical_notes_appointments`

Retrieves Epic clinical notes appointments features for a patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_appointments`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `epic_clinical_notes_appointments`
- **Time Field**: `None`

### `get_epic_encounters`

Retrieves epic_encounters features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_encounters`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `epic_encounters`
- **Time Field**: `None`

### `get_epic_imaging_reports`

Retrieves epic_imaging_reports features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_imaging_reports`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `epic_imaging_reports`
- **Time Field**: `None`

### `get_epic_lab_results`

Retrieves epic_lab_results features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_lab_results`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `epic_lab_results`
- **Time Field**: `None`

### `get_epic_medical_history`

Retrieves epic_medical_history features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_medical_history`
- **Signature**: `(current_pat_client_id_code, target_date_range, pat_batch, config_obj=None, cohort_searcher_with_terms_and_search=None, t=None)`
- **Elasticsearch Index**: `epic_medical_history`
- **Time Field**: `None`

### `get_epic_orders`

Retrieves Epic orders features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_orders`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `epic_orders`
- **Time Field**: `None`

### `get_epic_patients`

Retrieves epic_patients features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_patients`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `epic_patients`
- **Time Field**: `None`

### `get_expected_columns_for_table`

Returns the expected columns for a given table based on MAPPINGS.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(table_name: str, schema: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_free_gpu`

Identifies and returns the GPU with the most available free memory.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_guess_datetime_column`

Finds the single column most likely to be a datetime column.

- **Module**: `pat2vec.util.elasticsearch_methods`
- **Signature**: `(df: pd.DataFrame, threshold: float=0.2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_height_features`

Retrieves height-related features for a patient within a specified date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_height`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[int, int, int] | tuple[int, int, int, int, int, int], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_hosp_site`

Retrieves CORE_HospitalSite features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_hosp_site`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_index_config_for_method`

Get the index configuration for a specific get method.

- **Module**: `pat2vec.util.elasticsearch_index_config`
- **Signature**: `(method_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_index_for_method`

Retrieves the default Elasticsearch index for a given `get` method.

- **Module**: `pat2vec.util.get_method_index_map`
- **Signature**: `(method_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_label_hierarchy`



- **Module**: `pat2vec.pat2vec_semantic.document_labeller.label_normalizer`
- **Signature**: `(labels: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_label_hierarchy`

Get label hierarchy mapping fine-grained to coarse labels.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.label_normalizer`
- **Signature**: `(labels: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_llm_classification_summary`

Generate summary statistics from LLM classification results.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, type_column: str='llm_document_type')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_llm_classification_summary`

Generate summary statistics from LLM classification results.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, type_column: str='llm_document_type')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_logger`

Get a logger instance without automatic context filtering.

- **Module**: `pat2vec.util.logging`
- **Signature**: `(name: str='pat2vec')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_appointments`

Retrieves a merged batch of appointments for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_bloods`

Retrieves a merged batch of blood test observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_bmi`

Retrieves a merged batch of BMI-related observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_demo`

Retrieves a merged batch of demographic information for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_diagnostics`

Retrieves a merged batch of diagnostic orders for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_drugs`

Retrieves a merged batch of drug orders for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_epr_docs`

Retrieves a merged batch of EPR documents for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_height`

Retrieves a merged batch of height-related observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_mct_docs`

Retrieves a merged batch of MCT documents for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_news`

Retrieves a merged batch of NEWS observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_obs`

Retrieves a merged batch of specific observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_reports`

Retrieves a merged batch of reports for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_textual_obs_docs`

Retrieves a merged batch of textual observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_merged_pat_batch_weight`

Retrieves a merged batch of weight-related observations for a list of patients.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_list: list[str], search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_method_config`

Retrieves the configuration for a given search method.

- **Module**: `pat2vec.util.get_method_param_config`
- **Signature**: `(method_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_migration_v0_4_0`

Get schema migration for v0.4.0 (first production migration).

- **Module**: `pat2vec.util.database_migrations`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_model_embedding_dim`

Get the default embedding dimension for a model.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.model_loader`
- **Signature**: `(model_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_model_loader_class`

Lazy import ModelLoader to avoid circular dependencies.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.training_pipeline`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_model_version`

Get the current model version identifier.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_news`

Retrieves NEWS/NEWS2 features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_news`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[tuple[int, int], tuple[int, int]], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, fields_override: list[str] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_news_features`

Retrieves NEWS-related features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_news`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[int, int, int, int, int, int], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_ngram_patterns_from_query`

Generate n-gram patterns from query definition and aliases.

- **Module**: `pat2vec.pat2vec_semantic.doctype.ngram_patterns`
- **Signature**: `(query_definition: str, aliases: list[str], ngram_size: int=2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_note_template`

Gets an appropriate clinical note template based on specialty, note type, and age.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(specialty: str, note_type: str, patient_age: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_obs_features`

Retrieves observation features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_obs`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: DateRange, pat_batch: pd.DataFrame, search_term: str, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_or_create_annotations_for_text`

Create annotations with correct positions within the given text.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Signature**: `(text: str, sample_annotations_data: dict[str, Any], document_id: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_or_create_anonymizer`

Get a pre-cached DeIdAnonymizer or create one if needed.

- **Module**: `pat2vec.util.anonymise_raw_docs`
- **Signature**: `(model_path: str | Path, cached_anonymizers: dict[str, Any] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat2vec_config`

Create a DatabaseConfig with auto-detected pat2vec tables.

- **Module**: `pat2vec.joint_distribution_generator.database.helpers`
- **Signature**: `(db_path: str, id_column: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat2vec_tables`

Get all pat2vec tables from a SQLite database.

- **Module**: `pat2vec.joint_distribution_generator.database.helpers`
- **Signature**: `(db_path: str, include_annotations: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_appointments`

Retrieves a batch of appointments for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_appointments`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_ascribe_translog`

Retrieves a batch of ascribe_translog data for a patient using nhsnumber.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_ascribe_translog`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_bloods`

Retrieves a batch of blood test observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_bloods`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_bmi`

Retrieves a batch of BMI-related observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_bmi`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any, search_term: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_demo`

Retrieves a batch of demographic information for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_demo`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_diagnostics`

Retrieves a batch of diagnostic orders for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_diagnostics`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_drugs`

Retrieves a batch of medication orders for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_drugs`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epic_clinical_notes_annotations`

Retrieves or creates annotations for a patient's Epic clinical notes batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epic_clinical_notes_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epic_clinical_notes_appointments_annotations`

Retrieves or creates annotations for a patient's Epic clinical notes appointments batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epic_clinical_notes_appointments_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epic_imaging_reports_annotations`

Retrieves or creates annotations for a patient's Epic imaging reports batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epic_imaging_reports_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epic_medical_history_annotations`

Retrieves or creates annotations for a patient's Epic medical history batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epic_medical_history_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epic_orders_annotations`

Retrieves or creates annotations for a patient's Epic orders batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epic_orders_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epr_docs`

Retrieves a batch of EPR documents for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epr_docs`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_epr_docs_annotations`

Retrieves or creates annotations for a patient's EPR document batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_epr_docs_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_height`

Retrieves a batch of height-related observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_height`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_mct_docs`

Retrieves a batch of MCT (MRC clinical notes) documents for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_mct_docs`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_mct_docs_annotations`

Retrieves or creates annotations for a patient's MCT document batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_mct_docs_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_news`

Retrieves a batch of NEWS score observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_news`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any, search_term: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_obs`

Retrieves a batch of specific observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_obs`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_reports`

Retrieves a batch of reports for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_reports`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_reports_docs_annotations`

Retrieves or creates annotations for a patient's reports batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_reports_docs_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_textual_obs_annotation_batch`

Retrieves or creates annotations for a textual observation batch.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_textual_obs_annotations`

Retrieves or creates annotations for a patient's textual observation batch.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_textual_obs_annotations`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cat: Any, t: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_textual_obs_docs`

Retrieves a batch of textual observation documents for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_textual_obs_docs`
- **Signature**: `(current_pat_client_id_code: str, search_term: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_batch_weight`

Retrieves a batch of weight-related observations for a patient.

- **Module**: `pat2vec.patvec_get_batch_methods.main_get_pat_batch_weight`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any, search_term: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch`

Retrieves or creates the annotation batch for a patient's documents.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_epic_clinical_notes`

Retrieves or creates the annotation batch for a patient's Epic clinical notes.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_epic_clinical_notes_appointments`

Retrieves or creates the annotation batch for a patient's Epic clinical notes appointments.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_epic_imaging_reports`

Retrieves or creates the annotation batch for a patient's Epic imaging reports.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_epic_medical_history`

Retrieves or creates the annotation batch for a patient's Epic medical history.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_epic_orders`

Retrieves or creates the annotation batch for a patient's Epic orders.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_mct`

Retrieves or creates the annotation batch for a patient's MCT documents.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_document_annotation_batch_reports`

Retrieves or creates the annotation batch for a patient's reports.

- **Module**: `pat2vec.util.methods_annotation_get_pat_document_annotation_batch`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pat_ipw_record`

Retrieves a patient's Individual Patient Window (IPW) record.

- **Module**: `pat2vec.util.post_processing_get_pat_ipw_record`
- **Signature**: `(current_pat_idcode: str, config_obj: Any | None=None, annot_filter_arguments: dict[str, Any] | None=None, filter_codes: list[Any] | None=None, mode: str='earliest', verbose: int=0, include_mct: bool=True, include_textual_obs: bool=True, include_epic_clinical_notes: bool=True, include_epic_clinical_notes_appointments: bool=True, include_epic_imaging_reports: bool=True, include_epic_medical_history: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_patient_features_status`

Get status of all feature types for a specific patient.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_id: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_patient_timeline_dummy`

Gets a realistic dummy patient timeline with clinical note content.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(client_id_code: str, patient_age: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_patient_timeline_dummy`

Retrieves a random patient timeline from a pre-generated CSV file.

- **Module**: `pat2vec.util.dummy_data_generation.sequence_generators`
- **Signature**: `(client_idcode: str, output_path: str=os.path.join('test_files', 'dummy_timeline.csv'))`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_patient_timeline_dummy`

Retrieves a random patient timeline from a pre-generated CSV file.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(client_idcode: str, output_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_patients_by_status`

Get patients grouped by their processing status for a feature type.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, feature_type: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_pending_patients`

Get list of patients with pending status for a specific feature type.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, feature_type: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_processing_state`

Get the current processing state for a patient/feature combination.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_id: str, feature_type: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_processing_summary`

Get a comprehensive summary of processing state across all patients.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_query_section_patterns`

Generate section patterns based on query concept terms.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_patterns`
- **Signature**: `(query_definition: str, aliases: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_ram_usage`

Returns current RAM usage in GB.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_search_client_idcode_list_from_nhs_number_list`

Retrieves a unique list of hospital IDs from a list of NHS numbers.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(nhs_numbers: list[str], pat2vec_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_search_defaults`

Gets default parameter values for a search method.

- **Module**: `pat2vec.util.search_method_mixin`
- **Signature**: `(method_name: str, time_field_override: str | None=None, index_name_override: str | None=None, client_idcode_term_name_override: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_section_stats_for_doc`

Get detailed section matching statistics for a single document.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(text: str, query_name: str, definition: str='', aliases: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_snomed_api_key`

Get SNOMED API key from environment variables or default credentials.

- **Module**: `pat2vec.util.credentials`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_standard_query`

Get a registered standard query by name.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `(name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_start_end_year_month`

Calculates start and end date components based on a time interval.

- **Module**: `pat2vec.util.get_start_end_year_month`
- **Signature**: `(target_date_range: tuple[int, int, int] | tuple[Any, Any] | tuple[Any] | list[Any], config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_table_info`

Get information about each pat2vec table's schema.

- **Module**: `pat2vec.joint_distribution_generator.database.helpers`
- **Signature**: `(db_path: str, include_annotations: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_text_column`

Get the appropriate text content column name based on available columns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_text_columns_for_table`

Get the text column(s) to anonymize for a given raw data table.

- **Module**: `pat2vec.util.anonymise_raw_docs`
- **Signature**: `(table_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_top_matches`

Get top matching documents for a specific query.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_scoring`
- **Signature**: `(scored_df: pd.DataFrame, query_name: str, n: int=10, method: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_treatment_docs_by_iterative_multi_term_cohort_searcher_no_terms_fuzzy`

Searches for documents using a list of terms and returns the results.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(pat2vec_obj: Any, term_list: list[str], overwrite: bool=False, overwrite_search_term: str | None=None, append: bool=False, verbose: int=0, mct: bool=True, epic_medical_history: bool=True, epic_imaging_reports: bool=True, epic_clinical_notes: bool=True, epic_clinical_notes_appointments: bool=True, textual_obs: bool=True, epr_docs: bool=True, additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_treatment_records_by_drug_order_name`

Retrieves drug order records from Elasticsearch that match a search term.

- **Module**: `pat2vec.util.pre_get_drug_treatment_docs`
- **Signature**: `(pat2vec_obj: Any, term: str, verbose: int=0, all_fields: bool=False, column_fields_to_match: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_treatment_records_by_drug_order_name_epic`

Retrieves drug order records from the 'epic_orders' index matching a search term.

- **Module**: `pat2vec.util.pre_get_drug_treatment_docs`
- **Signature**: `(pat2vec_obj: Any, term: str, verbose: int=0, column_fields_to_match: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_umls_api_key`

Get UMLS API key from environment variables or default credentials.

- **Module**: `pat2vec.util.credentials`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `get_vte_status`

Retrieves CORE_VTE_STATUS features for a patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_vte_status`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_vte_status_features`

Wrapper around `get_vte_status`, kept for callers that use this name.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_vte_status`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple, pat_batch: pd.DataFrame, config_obj: Any=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

### `get_weight_features`

Retrieves weight-related features for a patient within a specified date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_weight`
- **Signature**: `(current_pat_client_id_code: str, target_date_range: tuple[int, int, int, int, int, int], pat_batch: pd.DataFrame, config_obj: Any | None=None, cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None)`
- **Elasticsearch Index**: `observations`
- **Time Field**: `None`

## SEARCH Methods

### `search_appointments`

Searches for appointment data for a specific patient within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_appointments`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, client_id_codes=None, appointments_time_field='AppointmentDateTime', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string=None, index_name: str='pims_apps*', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_ascribe_translog`

Searches for ascribe translog data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_ascribe_translog`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, nhs_numbers=None, casenumber=None, time_field='logdatetime', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string=None, index_name: str='ascribe_translog', term_name: str | None=None, output_filename: str | None='ascribe_translog_results.csv', overwrite: bool=False, config_obj: object | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_bed_data`

Searches for bed data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bed`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, bed_time_field: str=_DEFAULT_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, search_term: str=BED_SEARCH_TERM, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_bloods_data`

Searches for bloods data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bloods`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, bloods_time_field: str='basicobs_entered', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='basic_observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_bmi_observations`

Searches for BMI, weight and height observations within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_bmi`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str=_DEFAULT_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_cohort`

Searches for a cohort of patients' demographic data within a date range.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(patlist: list[str], pat2vec_obj: Any, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, additional_filters: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_core_o2_observations`

Searches for CORE_SpO2 observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core02`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, search_term: str='CORE_SpO2', additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None='core_o2_search_results.csv', overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_core_resus_observations`

Searches for CORE_RESUS_STATUS observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core_resus`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_covid`

Searches for COVID-19 test observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_covid`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='basicobs_entered', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, client_idcode_term_name: str='client_idcode.keyword', index_name: str='basic_observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_demographics`

Searches for demographics data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demo`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, demographics_time_field: str=_DEFAULT_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epr_documents', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_diagnostic_orders`

Searches for diagnostic order data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_diagnostics`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, diagnostic_time_field: str=_DEFAULT_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='order', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_drug_orders`

Searches for drug/medication orders within a specified date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, drug_time_field: str='order_createdwhen', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='order', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_clinical_notes`

Searches for Epic clinical notes data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, patient_durable_keys=None, id_field_name='document_PatientDurableKey', time_field='document_CreatedWhen', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str=2025, end_month: int | str=12, end_day: int | str=12, additional_custom_search_string=None, index_name: str='epic_clinical_notes', output_filename: str | None='epic_clinical_notes_results.csv', overwrite: bool=False, config_obj: object | None=None, t: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_clinical_notes_appointments`

Searches for Epic clinical notes related to appointments within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_appointments`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, patient_durable_keys: str | list[str] | None=None, id_field_name: str=_ID_FIELD, time_field: str=_TIME_FIELD_ES, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epic_clinical_notes_appointments', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_clinical_notes_appointments_annotations_data`

Searches for Epic clinical notes appointments annotations data.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_clinical_notes_appointments_annotations`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable | None=None, client_id_codes: str | list[str] | None=None, epic_clinical_notes_appointments_time_field: str='updatetime', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='basic_observations', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_encounters`

Searches for Epic encounter data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_encounters`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, patient_durable_keys: str | list[str] | None=None, id_field_name: str='activity_PatientDurableKey', time_field: str='activity_AdmissionDate', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epic_encounters', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_imaging_reports`

Searches for Epic imaging reports data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_imaging_reports`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, patient_durable_keys=None, id_field_name='document_PatientDurableKey', time_field='document_CreatedWhen', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string=None, index_name: str='epic_imaging_reports', output_filename: str | None='epic_imaging_reports_results.csv', overwrite: bool=False, config_obj: object | None=None, t: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_lab_results`

Searches for Epic lab results data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_lab_results`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, patient_durable_keys=None, id_field_name='document_PatientDurableKey', time_field='document_CollectedDate', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string=None, index_name: str='epic_lab_results', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_medical_history`

Searches for Epic medical history data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_medical_history`
- **Signature**: `(cohort_searcher_with_terms_and_search=None, patient_durable_keys=None, id_field_name='document_PatientDurableKey', time_field='document_CreatedWhen', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str=2025, end_month: int | str=12, end_day: int | str=12, additional_custom_search_string=None, index_name: str='epic_medical_history', output_filename: str | None='epic_medical_history_results.csv', overwrite: bool=False, config_obj: object | None=None, t: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_orders`

Searches for Epic orders data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_orders`
- **Signature**: `(cohort_searcher_with_terms_and_search: Any | None=None, patient_durable_keys: str | list[str] | None=None, id_field_name: str='document_PatientDurableKey', time_field: str='document_UpdatedWhen', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epic_orders', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None, t: tqdm | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_orders_annotations_data`

Searches for Epic order annotations data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_orders_annotations`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, epic_time_field: str='updatetime', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epic_orders_annotations', output_filename: str | None=None, overwrite: bool=False, config_obj: object | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_epic_patients`

Searches for Epic patient data for patients within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_epic_patients`
- **Signature**: `(cohort_searcher_with_terms_and_search: Any | None=None, patient_durable_keys: str | list[str] | None=None, id_field_name: str='patient_DurableKey', time_field: str='patient_BirthDate', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='epic_patients', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_height_observations`

Searches for Height-related observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_height`
- **Signature**: `(cohort_searcher_with_terms_and_search: Any | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_hospital_site`

Search hospital site observations via cohort search API.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_hosp_site`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, client_idcode_term_name: str='client_idcode.keyword', index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_news_observations`

Searches for NEWS/NEWS2 observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_news`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None='news_search_results.csv', overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_obs_data`

Searches for observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_obs`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str=_DEFAULT_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None, search_term: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_smoking`

Searches for CORE_SmokingStatus observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_smoking`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, client_idcode_term_name: str='client_idcode.keyword', index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_vte`

Searches for CORE_VTE_STATUS observations.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_vte_status`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str=VTE_TIME_FIELD, fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, client_idcode_term_name: str='client_idcode.keyword', index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `search_weight_observations`

Searches for Weight-related observation data within a date range.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_weight`
- **Signature**: `(cohort_searcher_with_terms_and_search: Callable[..., pd.DataFrame] | None=None, client_id_codes: str | list[str] | None=None, observations_time_field: str='observationdocument_recordeddtm', fields_override: list[str] | None=None, start_year: int | str=1995, start_month: int | str=1, start_day: int | str=1, end_year: int | str | None=None, end_month: int | str | None=None, end_day: int | str | None=None, additional_custom_search_string: str | None=None, index_name: str='observations', output_filename: str | None=None, overwrite: bool=False, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

## UTILITY Methods

### `ablate_by_stage`

Compute metrics when ablating stages.

- **Module**: `pat2vec.pat2vec_semantic.doctype.evaluate`
- **Signature**: `(df: pd.DataFrame, query_names: list[str], label_col: str='label')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `add_all_patients_methods_to_main`

Add search_all_patients methods to the main pat2vec class.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_all_patients`
- **Signature**: `(main_class)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `add_offset_column`

Adds a new column with a time offset from a starting datetime column.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(dataframe: pd.DataFrame, start_column_name: str, offset_column_name: str, time_offset: timedelta | Any, verbose: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `aggregate_chunk_scores`

Aggregate classification scores across chunks.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.document_chunker`
- **Signature**: `(chunk_results: list[dict[str, Any]], aggregation_method: str='max')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `aggregate_classification_votes`

Aggregate classification votes across multiple queries.

- **Module**: `pat2vec.pat2vec_semantic.doctype.pipeline`
- **Signature**: `(scored_df: pd.DataFrame, query_names: list[str], method: str='weighted_confidence', threshold_method: str='adaptive')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `aggregate_dataframe_mean`

Aggregates a DataFrame by taking the mean of numeric columns.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, group_by_column: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `aggregate_patients_with_hits`

Aggregate search results to patient level.

- **Module**: `pat2vec.pat2vec_patients.patient_aggregation`
- **Signature**: `(documents_df: pd.DataFrame, patients_col: str='client_idcode', score_threshold: float=0.5, min_docs: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `analyze_client_codes`

Analyzes and clusters client ID codes based on their structure.

- **Module**: `pat2vec.pat2vec_pat_list.get_patient_treatment_list`
- **Signature**: `(client_idcode_list: list[str], min_val: int=3)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `annot_pat_batch_docs`

Annotates a batch of patient documents using a MedCAT model.

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, cat: Any, config_obj: Any, t: Any, text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `anonymize_column`

Convenience function to anonymize a DataFrame column with deterministic hashing.

- **Module**: `pat2vec.util.anonymize_column`
- **Signature**: `(df: pd.DataFrame, column_name: str='client_idcode', key: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `anonymize_dataframe_for_raw_table`

Anonymize text columns in a DataFrame for a specific raw data table.

- **Module**: `pat2vec.util.anonymise_raw_docs`
- **Signature**: `(df: pd.DataFrame, table_name: str, model_path: str | Path | None=None, redact: bool=True, suffix: str='_anonymized', inplace: bool=False, anonymizer: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `anonymize_dataframe_quick`

Quickly anonymize one or more columns in a DataFrame.

- **Module**: `pat2vec.util.anonymisation_deid_documents`
- **Signature**: `(df: pd.DataFrame, text_columns: str | list[str], model_path: str | Path, redact: bool=True, suffix: str='_anonymized', inplace: bool=False, n_process: int=1, batch_size: int=100)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `anonymize_feature_names`

Anonymizes DataFrame column names, preserving prefixes and suffixes.

- **Module**: `pat2vec.util.anonymisation_data_methods`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `anonymize_single_text`

Quickly anonymize a single text string.

- **Module**: `pat2vec.util.anonymisation_deid_documents`
- **Signature**: `(text: str, model_path: str | Path, redact: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `appendAge`

Calculates current age and appends it as a new 'age' column.

- **Module**: `pat2vec.pat2vec_search.data_helper_functions`
- **Signature**: `(dataFrame: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `appendAgeAtRecord`

Calculates age at the time of record and appends it as 'ageAtRecord'.

- **Module**: `pat2vec.pat2vec_search.data_helper_functions`
- **Signature**: `(dataFrame: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `append_age_at_record_series`

Calculates age at record time for a single row (passed as a Series).

- **Module**: `pat2vec.pat2vec_search.data_helper_functions`
- **Signature**: `(series: pd.Series)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `append_regex_term_counts`

Counts occurrences of regex patterns in a DataFrame's text column.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, terms: list[str], text_column: str='body_analysed', debug: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `append_to_file`

Appends a requirement to a file, followed by a newline.

- **Module**: `pat2vec.util.compile_requirements`
- **Signature**: `(filename: str, requirement: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_bloods_data_type_filter`

Applies data type filters to a DataFrame of bloods data.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_appointments_filters`

Applies data type filters to a DataFrame of appointment records.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_bmi_filters`

Applies data type filters to a DataFrame of BMI/weight/height observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_core_02_filters`

Applies data type filters to a DataFrame of CORE_SpO2 observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_core_resus_filters`

Applies data type filters to a DataFrame of CORE_RESUS_STATUS observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_covid_filters`

Applies data type filters to a DataFrame of COVID-19 test observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_diagnostics_filters`

Applies data type filters to a DataFrame of diagnostic orders.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_drugs_filters`

Applies data type filters to a DataFrame of drug orders.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_clinical_notes_appointments_filters`

Applies data type filters to a DataFrame of Epic clinical notes appointments.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_clinical_notes_filters`

Applies data type filters to a DataFrame of Epic clinical notes.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_imaging_reports_filters`

Applies data type filters to a DataFrame of Epic imaging reports.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_lab_results_filters`

Applies data type filters to a DataFrame of Epic lab results.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_medical_history_filters`

Applies data type filters to a DataFrame of Epic medical history.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_orders_filters`

Applies data type filters to a DataFrame of Epic orders.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epic_patients_filters`

Applies data type filters to a DataFrame of Epic patients.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_epr_docs_filters`

Applies data type filters to a DataFrame of EPR documents.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_mct_docs_filters`

Applies data type filters to a DataFrame of MCT documents.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_news_filters`

Applies data type filters to a DataFrame of NEWS observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_obs_filters`

Applies generic data type filters to a DataFrame of general observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_reports_filters`

Applies data type filters to a DataFrame of reports.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `apply_data_type_textual_obs_filters`

Applies data type filters to a DataFrame of textual observations.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(config_obj: Any, batch_target: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `augment_dummy_annotations_file`

Increases the number of dummy annotations in the pickle file.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Signature**: `(target_count: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `benchmark_from_csv`

Run document retrieval benchmark on synthetic data.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_benchmark`
- **Signature**: `(csv_path, text_column='body_analysed', label_column='document_description', top_k=10, batch_size=1000)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `benchmark_from_dataframe`

Benchmark classifier on DataFrame.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.benchmark`
- **Signature**: `(df: pd.DataFrame, text_column: str='body_analysed', label_column: str='label')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `benchmark_long_documents`

Benchmark handling of long documents with chunking.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.benchmark`
- **Signature**: `(df: pd.DataFrame, classifier: Any, text_column: str='body_analysed', label_defs: dict[str, str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `benchmark_with_pipeline`

Run full pipeline benchmark.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.benchmark`
- **Signature**: `(df: pd.DataFrame, classifier: Any, text_column: str='body_analysed', label_column: str='label', mode: str='single')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `benchmark_with_threshold_sweep`

Benchmark with multiple threshold values.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.benchmark`
- **Signature**: `(df: pd.DataFrame, classifier: Any, label_defs: dict[str, str], text_column: str='body_analysed', thresholds: list[float] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `bulk_str_extract`

Applies multiple regex `extract` operations to a source column.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(target_colname_regex_pairs: dict[str, str], source_colname: str, df_name: pd.DataFrame, expand: bool)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `bulk_str_extract_round_robin`

Extracts text between a series of regex patterns in a round-robin fashion.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(target_dict: dict[str, str], df_name: pd.DataFrame, source_colname: str, expand: bool)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `bulk_str_findall`

Applies multiple regex `findall` operations to a source column.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(target_colname_regex_pairs: dict[str, str], source_colname: str, df_name: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calibrate_scores`

Apply calibration to scores.

- **Module**: `pat2vec.pat2vec_semantic.doctype.calibrate`
- **Signature**: `(scores: np.ndarray, calibration_model: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `calibrate_thresholds`

Calibrate thresholds for multiple queries based on score distributions.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(results_df: pd.DataFrame, query_names: list[str], text_col: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `changelog`

Generate changelog from git commits since last tag.

- **Module**: `pat2vec.cli`
- **Signature**: `(output: str | None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_csv_files_in_directory`

Recursively checks the integrity of all CSV files in a directory.

- **Module**: `pat2vec.util.methods_post_get`
- **Signature**: `(directory: str, verbosity: int=0, ignore_outputs: bool=True, ignore_output_vectors: bool=True, delete_broken: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_csv_integrity`

Checks the integrity of a single CSV file.

- **Module**: `pat2vec.util.methods_post_get`
- **Signature**: `(file_path: str, verbosity: int=0, delete_broken: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_list_presence`

Checks if any string in a list is present in a specified DataFrame column,

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(df, column, lst, annot_filter_arguments=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_pat_document_annotation_complete`

Checks if a patient's document annotation data already exists (file or database).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_patients_existence`

Checks which patient IDs exist in Elasticsearch using terms aggregation.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(patient_ids: list[str], index_name: str | list[tuple[str, str]]='epr_documents', id_field: str='client_idcode.keyword', config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_patients_existence`

Checks which patient IDs exist in Elasticsearch using terms aggregation.

- **Module**: `pat2vec.util.elasticsearch_methods`
- **Signature**: `(patient_ids: list[str], index_name: str | list[tuple[str, str]]='epr_documents', id_field: str='client_idcode.keyword', config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_sqlite_db_integrity`

Check SQLite database file integrity including WAL/SHM files.

- **Module**: `pat2vec.util.simplified_api.database`
- **Signature**: `(db_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `check_system`

Run a simplified health check for pat2vec setup verification.

- **Module**: `pat2vec.util.health_check`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_batch`

Convenience wrapper for classify_documents that accepts simple string queries.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `(df: pd.DataFrame, queries: list[DocTypeQuery] | dict[str, str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_by_sections`

Classify documents by section matching against query-derived terms.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(df: pd.DataFrame, query_name: str, text_col: str='body_analysed', definition: str='', aliases: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_by_sections_batch`

Classify documents against multiple section-based queries.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(df: pd.DataFrame, query_names: list[str] | None=None, text_col: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_document_families`

Classify documents into families using unsupervised clustering.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_discovery`
- **Signature**: `(documents_df: pd.DataFrame, text_column: str='body_analysed', method: str='hdbscan', n_clusters: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_documents`

Classify documents against multiple queries using cascade scoring.

- **Module**: `pat2vec.pat2vec_semantic.doctype.pipeline`
- **Signature**: `(df: pd.DataFrame, queries: list[Any], text_col: str='body_analysed', desc_col: str='document_description', config: dict | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_documents`

Convenience function for batch classification.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.service`
- **Signature**: `(texts: list[str], labels: list[str], mode: str='single')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_documents`

Convenience function for document classification.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_classification`
- **Signature**: `(documents_df: pd.DataFrame, text_column: str='body_analysed', labels: list[str] | None=None, class_descriptions: dict[str, str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_documents_by_type`

Assign document type classifications based on likelihood scores.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_scoring`
- **Signature**: `(scored_df: pd.DataFrame, query_names: list[str], threshold: float | dict[str, float]=50.0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_multi`

Classify document with multiple possible labels.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.multi_label`
- **Signature**: `(text: str, candidate_labels: list[str], pipeline: PipelineType, hypothesis_template: str='This document is a {}.', threshold: float=0.5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_multi_with_descriptions`

Classify using label name + description combinations.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.multi_label`
- **Signature**: `(text: str, label_definitions: dict[str, str], pipeline: PipelineType, hypothesis_template: str='This document is a {}.', threshold: float=0.5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_single`

Classify document with exactly one predicted label.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.single_label`
- **Signature**: `(text: str, candidate_labels: list[str], pipeline: PipelineType, hypothesis_template: str='This document is a {}.')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `classify_single_with_descriptions`

Classify using label name + description combinations.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.classifiers.single_label`
- **Signature**: `(text: str, label_definitions: dict[str, str], pipeline: PipelineType, hypothesis_template: str='This document is a {}.')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clean_document_text`

Clean and validate document text.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.preprocessing`
- **Signature**: `(text, max_length: int=8000, min_length: int=50)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clean_document_text`

Clean and normalize document text.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.text_cleaner`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clean_observation_value`

Cleans an observation value to be used as a feature name.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_core02`
- **Signature**: `(value: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clear_cached_anonymizers`

Clear all cached DeIdAnonymizer instances to free memory.

- **Module**: `pat2vec.util.anonymise_raw_docs`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clear_document_store`

Clears the document store for fresh annotation generation.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clear_patient_features`

Deletes all features for a specific patient from the database.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(patient_id: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clear_patient_state`

Clear all processing state records for a patient.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_id: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `clear_table_column_cache`

Clear the table column inspection cache to free memory.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cli`

pat2vec - Clinical EHR Feature Extraction Tool

- **Module**: `pat2vec.cli`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cli_validate_config`

Validate pat2vec configuration without running processing.

- **Module**: `pat2vec.cli`
- **Signature**: `(path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_all`

Run all clustering and classification methods on documents.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed', method: str='all', model_name: str | None=None, model_path: str | None=None, ollama_base_url: str='http://localhost:11434', ollama_model: str='gemma2:latest', max_retries: int=3, timeout: int=300, enable_kmeans: bool=True, enable_hdbscan: bool=True, enable_hierarchical: bool=True, enable_semantic_clustering: bool=True, enable_llm_classification: bool=True, use_approximate: bool=False, batch_size: int=1000, show_progress: bool=False, verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_all`

Run all clustering and classification methods on documents.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed', method: str='all', model_name: str | None=None, model_path: str | None=None, ollama_base_url: str='http://localhost:11434', ollama_model: str='gemma2:latest', max_retries: int=3, timeout: int=300, enable_kmeans: bool=True, enable_hdbscan: bool=True, enable_hierarchical: bool=True, enable_semantic_clustering: bool=True, enable_llm_classification: bool=True, use_approximate: bool=False, batch_size: int=1000, show_progress: bool=False, verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_approximate`

Cluster documents using approximate nearest neighbor search.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], method: str='hnsw', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_approximate`

Cluster documents using approximate nearest neighbor search.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], method: str='hnsw', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_batched`

Cluster documents in batches for memory efficiency.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], batch_size: int=32, method: str='kmeans', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_batched`

Cluster documents in batches for memory efficiency.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], batch_size: int=32, method: str='kmeans', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_by_queries`

Cluster documents using query-based semantic similarity.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed', method: str='all', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_by_queries`

Cluster documents using query-based semantic similarity.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed', method: str='all', model_name: str | None=None, model_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_streaming`

Cluster documents using streaming approach for very large datasets.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], model_name: str | None=None, model_path: str | None=None, batch_size: int=1000)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_streaming`

Cluster documents using streaming approach for very large datasets.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], model_name: str | None=None, model_path: str | None=None, batch_size: int=1000)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_with_llm_classification`

Classify documents into query categories using LLM or semantic similarity.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], model_name: str | None=None, model_path: str | None=None, ollama_base_url: str='http://localhost:11434', ollama_model: str='gemma2:latest', max_retries: int=3, timeout: int=300, show_progress: bool=False, verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_docs_with_llm_classification`

Classify documents into query categories using LLM or semantic similarity.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], model_name: str | None=None, model_path: str | None=None, ollama_base_url: str='http://localhost:11434', ollama_model: str='gemma2:latest', max_retries: int=3, timeout: int=300, show_progress: bool=False, verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_documents`

Cluster documents using their embeddings.

- **Module**: `pat2vec.pat2vec_clustering.clustering`
- **Signature**: `(df: pd.DataFrame, embedding_col: str='embedding', n_clusters: int | None=None, method: str='kmeans', min_df: int=2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_documents`

Cluster documents using their embeddings.

- **Module**: `pat2vec.pat2vec_semantic.clustering.clustering`
- **Signature**: `(df: pd.DataFrame, embedding_col: str='embedding', n_clusters: int | None=None, method: str='kmeans', min_df: int=2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cluster_to_query`

Convert a cluster to a DocTypeQuery definition.

- **Module**: `pat2vec.pat2vec_semantic.doctype.discover`
- **Signature**: `(df: pd.DataFrame, cluster_id: int | str, query_name: str | None=None, text_col: str='body_analysed', desc_col: str='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `coerce_document_df_to_medcat_trainer_input`

Prepares a DataFrame for MedCAT trainer input format.

- **Module**: `pat2vec.util.post_processing_medcat`
- **Signature**: `(df: pd.DataFrame, text_column_value: str='body_analysed', name_value: str='_id')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_profile`

Generate cohort profile report and export to specified format.

- **Module**: `pat2vec.util.analysis`
- **Signature**: `(df: pd.DataFrame, output_format: str='csv')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_no_terms`

Searches an index using only a query string.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(index_name: str, fields_list: list[str], search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_no_terms_fuzzy`

Searches an index using different query string methods.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(index_name: str, fields_list: list[str], search_string: str, method: str='fuzzy', fuzzy: int=2, slop: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_with_terms_and_search`

Searches a cohort using a term filter and a query string.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(index_name: str, fields_list: list[str], term_name: str, entered_list: list[str], search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_with_terms_and_search_dummy`

Generates dummy data based on simulated Elasticsearch query parameters.

- **Module**: `pat2vec.util.dummy_data_generation.observation_router`
- **Signature**: `(index_name: str, fields_list: list[str], term_name: str, entered_list: list[str], search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_with_terms_and_search_dummy`

Generates dummy data based on simulated Elasticsearch query parameters.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(index_name: str, fields_list: list[str], term_name: str, entered_list: list[str], search_string: str, global_start_day: int | None=None, global_end_day: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_with_terms_and_search_multi`

Searches a cohort in parallel using multiple processes.

- **Module**: `pat2vec.pat2vec_search.search_multiprocess`
- **Signature**: `(index_name: str, fields_list: list[str], term_name: str, entered_list: list[str], search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cohort_searcher_with_terms_no_search`

Searches a cohort using only a term-level filter.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(index_name: str, fields_list: list[str], term_name: str, entered_list: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `collapse_df_to_mean`

Collapses a DataFrame to means and saves/merges with an output file.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, output_filename: str='output.csv', client_idcode_string: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `combine_section_and_embedding_scores`

Combine section-based and embedding-based scores.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(section_scores: np.ndarray, embedding_scores: np.ndarray | None=None, threshold: float=0.4)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `command_analyze`

Handle analyze command.

- **Module**: `pat2vec.joint_distribution_generator.cli.cli`
- **Signature**: `(args: argparse.Namespace)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `command_generate`

Handle generate command.

- **Module**: `pat2vec.joint_distribution_generator.cli.cli`
- **Signature**: `(args: argparse.Namespace)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_blood_test_results`

Compare blood test results between original and synthetic data.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], blood_tables: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_categorical`

Compare categorical distribution for a specific column.

- **Module**: `pat2vec.joint_distribution_generator.validation.marginal_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]] | None=None, column: str='', top_n: int=5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_categorical_joint`

Compare joint distribution of two categorical columns.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], col1: str='source_table', col2: str='obscatalogmasteritem_displayname')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_categorical_joint_distribution`

Compare joint distribution of two categorical columns per patient.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], col1: str='source_table', col2: str='obscatalogmasteritem_displayname')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_correlations`

Compare correlation structure between original and synthetic data.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_document_fingerprints`

Compare two document fingerprints for exact match.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_similarity`
- **Signature**: `(fp1: str, fp2: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_ipw_annotation_rows`

Compares and prints differing rows from multiple annotation DataFrames.

- **Module**: `pat2vec.util.evaluation_methods`
- **Signature**: `(dataframes: list[pd.DataFrame], columns_to_print: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_patient_record_counts`

Compare record counts per patient between original and synthetic data.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_patient_time_spans`

Compare time spans between first and last records per patient.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], time_columns: dict[str, str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compare_source_tables`

Compare source table distribution between original and synthetic data.

- **Module**: `pat2vec.joint_distribution_generator.validation.marginal_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compile_patterns_cache`

Pre-compiles regex patterns for performance.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(patterns: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_adaptive_threshold`

Compute adaptive threshold based on score distribution characteristics.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(scores: np.ndarray, query_name: str | None=None, percentile_base: float=75.0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_calibration_curve`

Compute calibration curve (ECE).

- **Module**: `pat2vec.pat2vec_semantic.doctype.evaluate`
- **Signature**: `(scores: np.ndarray, labels: np.ndarray, n_bins: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_classification_metrics`

Compute classification evaluation metrics.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.metrics`
- **Signature**: `(y_true: list[str], y_pred: list[str], labels: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_correlation_matrix`

Compute correlation matrix between numeric columns.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(df: pd.DataFrame, numeric_columns: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_document_fingerprint`

Compute SHA256 fingerprint for document text.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_similarity`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_embed_scores`

Compute embedding-based scores for a query.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Signature**: `(df: pd.DataFrame, query_name: str, embedder: DenseEmbedder, desc_col: str='document_description', text_col: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_feature_stats`

Computes summary statistics for a feature column in the NEWS dataset.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_news`
- **Signature**: `(data: pd.DataFrame, column: str, feature_name: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_likelihood_scores`

Score documents against multiple queries using specified methods.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_scoring`
- **Signature**: `(documents_df: pd.DataFrame, queries: dict[str, str | list[str]], text_column: str='body_analysed', methods: list[str] | None=None, model_name: str='all-MiniLM-L6-v2', force_cpu: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_minhash`

Compute MinHash shingles for a document.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(text: str, ngram_size: int=3)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_multilabel_metrics`

Compute multi-label classification metrics.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.metrics`
- **Signature**: `(y_true: list[list[str]], y_pred: list[list[str]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_optimal_threshold`

Compute optimal classification threshold based on score distribution.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(scores: np.ndarray, ground_truth_mask: np.ndarray | None=None, method: str='percentile')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_rule_scores`

Compute all rule-based scores for a query.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(df: pd.DataFrame, query_name: str, text_col: str='body_analysed', desc_col: str='document_description', config: dict | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_score_statistics`

Compute score distribution statistics.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.metrics`
- **Signature**: `(scores: list[float])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_text_hash`

Compute SHA256 hash of normalized text for exact deduplication.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_thresholds_per_query`

Compute optimal thresholds for each query type adaptively.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(results_df: pd.DataFrame, query_names: list[str], method: str='adaptive')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `compute_top_k_accuracy`

Compute top-k accuracy.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.evaluation.metrics`
- **Signature**: `(ranked_labels: list[list[str]], true_labels: list[str], k: int=3)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_client_idcode_to_nhs_number`

Convert a list of client_idcodes (hospital numbers) to NHS numbers using epr_documents.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(client_idcodes: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_date`

Converts a date string in 'YYYY-MM-DD' format to a datetime object.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(date_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_key_to_hospital_numbers`

Convert a durable key to its corresponding hospital numbers.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_key: str, pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_key_to_mrn`

Convert a durable key to its corresponding MRNs.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_key: str, pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_key_to_nhs_numbers`

Convert a durable key to its corresponding NHS numbers.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_key: str, pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_key_to_source_id`

Convert a durable key to its corresponding Source IDs.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_key: str, pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_keys_to_hospital_numbers`

Convert a list of durable keys to their corresponding hospital numbers.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_keys: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_keys_to_mrns`

Convert a list of durable keys to their corresponding MRNs.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_keys: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_keys_to_nhs_numbers`

Convert a list of durable keys to their corresponding NHS numbers.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_keys: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_durable_keys_to_source_ids`

Convert a list of durable keys to their corresponding Source IDs.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(durable_keys: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_hospital_number_to_durable_key`

Convert a list of hospital numbers to a single durable key.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(hospital_numbers: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_hospital_numbers_to_durable_keys`

Convert a list of hospital numbers to their corresponding durable keys.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(hospital_numbers: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_mrn_to_durable_key`

Convert a list of MRNs to a single durable key.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(mrns: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_mrns_to_durable_keys`

Convert a list of MRNs to their corresponding durable keys.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(mrns: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_nhs_number_to_client_idcode`

Convert a list of NHS numbers to client_idcodes (hospital numbers) using epr_documents.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(nhs_numbers: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_nhs_number_to_durable_key`

Convert a list of NHS numbers to a single durable key.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(nhs_numbers: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_nhs_numbers_to_durable_keys`

Convert a list of NHS numbers to their corresponding durable keys.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(nhs_numbers: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_source_id_to_durable_key`

Convert a list of Source IDs to a single durable key.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(source_ids: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_source_ids_to_durable_keys`

Convert a list of Source IDs to their corresponding durable keys.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(source_ids: list[str], pat2vec_obj)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_timestamp_to_tuple`

Converts a timestamp string to a (year, month) tuple.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(timestamp: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `convert_true_to_float`

Converts 'True' strings to 1.0 and ensures columns are float.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, columns: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `copy_files_and_dirs`

Copies specified directories and files from a source location to a new destination.

- **Module**: `pat2vec.util.post_processing_utils`
- **Signature**: `(source_root: str, source_name: str, destination: str, items_to_copy: list[str] | None=None, loose_files: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `copy_project_folders_with_substring_match`

Copies project subfolders that match given substrings to a new versioned directory.

- **Module**: `pat2vec.util.methods_post_get`
- **Signature**: `(pat2vec_obj: Any, substrings_to_match: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `cosine_similarity_matrix`

Compute cosine similarity between queries and documents.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Signature**: `(query_embeddings: np.ndarray, document_embeddings: np.ndarray)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `count_files`

Recursively counts the number of files in a directory.

- **Module**: `pat2vec.util.post_processing_utils`
- **Signature**: `(path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `count_regex_patterns_per_row`

Counts multiple pattern groups simultaneously.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, patterns_dict: dict[str, list[str]], text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_argument_parser`

Create CLI argument parser.

- **Module**: `pat2vec.joint_distribution_generator.cli.cli`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_config_from_tables`

Create a DatabaseConfig with specified tables.

- **Module**: `pat2vec.joint_distribution_generator.database.helpers`
- **Signature**: `(db_path: str, tables: list[str], id_column: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_credentials_file`

Creates a template credentials.py file.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_drug_features_dataframe`

Creates the final drug features DataFrame.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(current_pat_client_id_code: str, drug_features: dict, original_data: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_empty_batch`

Create a generic empty DataFrame.

- **Module**: `pat2vec.util.batch_factory`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_empty_epr_batch`

Create an empty EPR batch DataFrame with required columns.

- **Module**: `pat2vec.util.batch_factory`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_empty_mct_batch`

Create an empty MCT batch DataFrame with required columns.

- **Module**: `pat2vec.util.batch_factory`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_empty_reports_batch`

Create an empty reports batch DataFrame with required columns.

- **Module**: `pat2vec.util.batch_factory`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_empty_textual_obs_batch`

Create an empty textual observation batch DataFrame with required columns.

- **Module**: `pat2vec.util.batch_factory`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_error_with_url`

Factory function to create errors with default documentation URLs.

- **Module**: `pat2vec.util.error_handling`
- **Signature**: `(base_error: type[PAT2VECCUSTOMERROR], message: str, error_code_prefix: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_evaluator_from_merged_output`

Create test queries and ground truth from merged batch output.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.integration`
- **Signature**: `(csv_path: str | Path, text_column: str='body_analysed', label_column: str='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_folders`

Creates folders for each patient in the specified paths.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(all_patient_list: list[str], config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_folders_annot_csv_wrapper`

Creates folders locally or remotely based on the configuration.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_folders_for_pat`

Creates folders for a single patient in the specified paths.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(patient_id: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_fusion_model`

Create a default fusion model that combines scored stages.

- **Module**: `pat2vec.pat2vec_semantic.doctype.pipeline`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_indexes`

Creates an index on the specified table and columns, if it doesn't already exist.

- **Module**: `pat2vec.util.migrate_to_db`
- **Signature**: `(engine, schema_name, table_name, index_columns)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_label_definitions`

Create label definitions for fine-tuning.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_finetune_benchmark`
- **Signature**: `(selected_labels: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_local_folders`

Creates local project directories for storing intermediate files.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_ner_results_dataframe`

Creates a Pandas DataFrame from NER evaluation dictionaries.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(fps, fns, tps, cui_prec, cui_rec, cui_f1, cui_counts, cat=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_nli_sample`

Create an NLI training sample.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.pair_generator`
- **Signature**: `(text: str, label_def: dict[str, Any], is_entailment: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_positive_pair`

Create a positive (text, description) pair.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.pair_generator`
- **Signature**: `(text: str, label_or_desc: str | dict, description: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_powerpoint_from_images`

Create a PowerPoint presentation from images in a specified folder.

- **Module**: `pat2vec.util.presentation_methods`
- **Signature**: `(folder_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_powerpoint_from_images_group`

Creates a PowerPoint presentation by grouping images in a folder.

- **Module**: `pat2vec.util.presentation_methods`
- **Signature**: `(folder_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_powerpoint_slides`

Creates a PowerPoint presentation with one image per slide.

- **Module**: `pat2vec.util.presentation_methods`
- **Signature**: `(images: list[str], folder_path: str, output_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_powerpoint_slides_client_idcode_groups`

Creates a PowerPoint presentation from grouped images.

- **Module**: `pat2vec.util.presentation_methods`
- **Signature**: `(image_groups: dict[str, list[str]], output_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_query_from_name`

Create a minimal query with just a name and optional definition.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `(query_name: str, definition: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_random_date_from_globals`

Generates a random datetime within a given month-level range.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(start_year: int, start_month: int, end_year: int, end_month: int, start_day: int | None=None, end_day: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_remote_folders`

Creates remote project directories for storing intermediate files via SFTP.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_schema_from_dataframe`

Creates or updates an Elasticsearch schema file based on a DataFrame.

- **Module**: `pat2vec.util.generate_elastic_schema`
- **Signature**: `(df: pd.DataFrame, index_name: str, config: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_search_function`

Factory function that creates a search function for a specific method.

- **Module**: `pat2vec.util.shared_search_factory`
- **Signature**: `(method_name: str, time_field_param_name: str, index_name: str, search_term: str | None=None, client_idcode_term_name: str | None='client_idcode.keyword')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `create_state_tables`

Create processing state tables if they don't exist.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dataframe_generator`

A generator that yields DataFrames from a list of DataFrames.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(list_of_dfs: list[pd.DataFrame])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `date_cleaner`

Formats specified datetime columns in a DataFrame to a given string format.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(df: pd.DataFrame, cols: list[str], date_format: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `deanonymize_column`

Convenience function to de-anonymize a DataFrame column.

- **Module**: `pat2vec.util.anonymize_column`
- **Signature**: `(df: pd.DataFrame, mapping: Mapping[str, str], column_name: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `deanonymize_feature_names`

De-anonymizes a list of feature names using a provided key.

- **Module**: `pat2vec.util.anonymisation_data_methods`
- **Signature**: `(anonymized_feature_names: list[str], anonymization_key: dict[str, str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `demo_to_latest`

Filters a demographics DataFrame to keep only the latest record per patient.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(demo_df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `deployment_mode_from_flags`

Convert old flag values to new mode enum.

- **Module**: `pat2vec.util.config_enums`
- **Signature**: `(testing: bool=False, testing_elastic: bool=False, dummy_medcat_model: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `detect_duplicates`

Detect duplicate documents using exact hash matching.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Signature**: `(df: pd.DataFrame, text_col: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `detect_report_format`

Detect report format structure using generic patterns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.document_type_patterns`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `detect_temporal_markers`

Detect temporal markers in text.

- **Module**: `pat2vec.pat2vec_semantic.doctype.textual_patterns`
- **Signature**: `(text: str, date_patterns: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `determine_document_date`

Determines realistic document creation date based on note type and context.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(admission_date: datetime | None, note_type: str, global_start_dt: datetime, global_end_dt: datetime)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `df_column_uniquify`

Ensures all column names in a DataFrame are unique.

- **Module**: `pat2vec.pat2vec_search.data_helper_functions`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `discover_document_families`

Convenience function for document clustering.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_discovery`
- **Signature**: `(documents_df: pd.DataFrame, method: str='hdbscan', text_column: str='body_analysed', **kwargs)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `discover_types`

Discover document types using clustering on embeddings.

- **Module**: `pat2vec.pat2vec_semantic.doctype.discover`
- **Signature**: `(df: pd.DataFrame, embedder: Any, min_cluster_size: int=5, max_clusters: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `docs_to_dataframe`

Batch helper: (json_data, doc, patient_id) triples -> ONE DataFrame.

- **Module**: `pat2vec.util.methods_annotation_json_to_dataframe`
- **Signature**: `(items: Iterable[tuple[dict[str, Any], pd.Series, str]], **kwargs: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `draw_document_samples`

Draws n random samples for each unique 'search_term' in a DataFrame.

- **Module**: `pat2vec.util.pre_processing`
- **Signature**: `(df: pd.DataFrame, n: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `drop_columns_with_all_nan`

Drops columns where all values are NaN.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dry_run`

Preview execution plan without running extraction.

- **Module**: `pat2vec.cli`
- **Signature**: `(config: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dummy_medcat_annotation_generator`

Loads a sample MedCAT annotation dictionary and returns annotations.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Signature**: `(text: str | None=None, document_id: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `dump_results`

Saves data to a file using pickle, either locally or remotely via SFTP.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(file_data: Any, path: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ensure_index`

Ensures a database index exists for a given column.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(connection: Any, table_name: str, schema_name: str | None, column_name: str, engine_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ensure_safe_db_access`

Access SQLite database safely.

- **Module**: `pat2vec.util.simplified_api.database`
- **Signature**: `(db_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `enum_exact_target_date_vector`

Creates a one-hot encoded date vector for a specific target date.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(target_date_range: tuple[int, int, int], current_pat_client_id_code: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `enum_target_date_vector`

Creates a one-hot encoded date vector for a target date.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(target_date_range: tuple[int, int, int], current_pat_client_id_code: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `estimate_prediction_confidence`

Estimate confidence for a prediction based on score distribution.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(score: float, scores_distribution: np.ndarray, query_scores: np.ndarray | None=None, method: str='distribution')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate`

Evaluate classification results against gold labels.

- **Module**: `pat2vec.pat2vec_semantic.doctype.evaluate`
- **Signature**: `(df: pd.DataFrame, query_names: list[str], label_col: str='label', score_cols_prefix: str='doctype_score')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate_distribution_fidelity`

Comprehensive evaluation of how well synthetic data matches original.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate_held_out_document_types`

Evaluate retrieval performance on held-out document types.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.evaluation`
- **Signature**: `(retriever: SemanticRetriever, all_queries: dict[str, list[int]], held_out_queries: list[str], k_values: list[int]=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate_model_comparison`

Compare retrieval performance of pretrained vs fine-tuned models.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.evaluation`
- **Signature**: `(pretrained_retriever: SemanticRetriever, fine_tuned_retriever: SemanticRetriever, query_to_relevant_docs: dict[str, list[int]], test_queries: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate_per_patient_fidelity`

Comprehensive per-patient fidelity evaluation.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], numeric_columns: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `evaluate_retrieval_system`

Evaluate retrieval system using existing document types as queries.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.integration`
- **Signature**: `(csv_path: str | Path, trained_retriever: SemanticRetriever, pretrained_retriever: SemanticRetriever | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `execute_search`



- **Module**: `pat2vec.util.shared_search_impl`
- **Signature**: `(cohort_searcher_with_terms_and_search, client_id_codes, time_field, fields_list, index_name, search_string, output_filename=None, overwrite=False, config_obj=None, id_field_name=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `exist_check`

Checks if a file or directory exists, either locally or remotely.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `explain_clusters`

Generate natural language explanations for top clusters.

- **Module**: `pat2vec.pat2vec_clustering.clustering`
- **Signature**: `(clusters_df: pd.DataFrame, n_top_clusters: int=5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `explain_clusters`

Generate natural language explanations for top clusters.

- **Module**: `pat2vec.pat2vec_semantic.clustering.clustering`
- **Signature**: `(clusters_df: pd.DataFrame, n_top_clusters: int=5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `export_for_labelling`

Export documents for manual labeling.

- **Module**: `pat2vec.pat2vec_semantic.doctype.calibrate`
- **Signature**: `(df: pd.DataFrame, scores_dict: dict[str, np.ndarray], n_samples: int=100, strategy: str='uncertainty', query_names: list[str] | None=None, output_path: str | pathlib.Path | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `export_result_json`

Export orchestration result to JSON file for external tool consumption.

- **Module**: `pat2vec.orchestration`
- **Signature**: `(result: dict[str, Any], output_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `export_scored_documents`

Export scored documents to CSV with optional score filtering.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_scoring`
- **Signature**: `(scored_df: pd.DataFrame, output_path: str, include_scores: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_all_features_simple`

Extract all patient features by running the pat2vec pipeline.

- **Module**: `pat2vec.util.simplified_api.build_methods`
- **Signature**: `(db_path: str, proj_name: str='project')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_cohort_patient_records`

Extract records from cohort structure grouped by patient.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(cohort: list[dict[str, Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_date_range`

Extracts a date range from a string.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(date_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_date_range`

Extracts a date range from a string.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(date_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_datetime_from_binary_columns`

Extracts datetime values from binary columns representing dates.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_datetime_from_binary_columns_chunk_reader`

Reads a CSV in chunks and extracts datetime from binary columns.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(filepath: str, chunk_size: int=1000)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_datetime_to_column`

Extracts datetime information from binary columns and creates a new column.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, drop: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_document_type_headers`

Extract document type headers from clinical text.

- **Module**: `pat2vec.pat2vec_semantic.doctype.document_type_patterns`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_dynamic_text_patterns`

Extract pattern matches from text using query-defined patterns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.textual_patterns`
- **Signature**: `(text: str, custom_patterns: dict[str, list[str]] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_hospital_numbers`

Extract hospital numbers from a comma-separated string.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(hospital_number_str: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_labels_from_medcat_annotation_export`

Extracts and validates labels from a MedCAT annotation export.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(df: pd.DataFrame, human_labels: pd.DataFrame, window: int=300, output_file: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_mrn`

Extract MRN (Medical Record Number) from a formatted string.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(mrn_str: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_nhs_number`

Extract NHS number from a formatted string.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(nhs_number_str: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_nhs_numbers`

Extracts all occurrences of "NHS" followed by a 10-digit number.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(input_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_patient_records`

Extract records grouped by patient_idcode.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_regex_matches`

Extracts actual matched strings from a DataFrame's text column.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, terms: list[str], text_column: str='body_analysed', return_all: bool=False, case_sensitive: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_search_term_obscatalogmasteritem_displayname`

Extracts a search term from an 'obscatalogmasteritem_displayname' query.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_search_term_obscatalogmasteritem_displayname`

Extracts a search term from an 'obscatalogmasteritem_displayname' query.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(search_string: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_section_headers`

Extract section headers from clinical document text.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.text_cleaner`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_section_headers_dynamic`

Extract section headers and their content from clinical text.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_section_headers_dynamic`

Extract section headers and content from clinical text.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_patterns`
- **Signature**: `(text: str, custom_sections: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_source_id`

Extract Source ID from a formatted string.

- **Module**: `pat2vec.util.patient_identifier_conversion`
- **Signature**: `(source_id_str: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_temporal_patterns`

Extracts dates, times, and durations from text using regex.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, text_column: str='body_analysed', pattern_types: list[str] | None=None, custom_patterns: dict[str, re.Pattern] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_treatment_id_list_from_docs`

Retrieves a list of unique client IDs from a treatment document.

- **Module**: `pat2vec.pat2vec_pat_list.get_patient_treatment_list`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `extract_types_from_csv`

Extracts all unique 'types' from CSV files within a given directory and its subdirectories.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(directory: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_and_select_rows`

Filter a dataframe based on a filter_column and filter_list, and return either the earliest or latest rows.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(dataframe: pd.DataFrame, filter_list: list[Any], verbosity: int=0, time_column: str='updatetime', filter_column: str='cui', mode: str='earliest', n_rows: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_and_update_csv`

Filters and updates CSV files in a target directory based on patient IPW records.

- **Module**: `pat2vec.util.post_processing_utils`
- **Signature**: `(target_directory: str, ipw_dataframe: pd.DataFrame, filter_type: str='after', verbosity: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_annot_dataframe`

Filters an annotation DataFrame based on specified criteria.

- **Module**: `pat2vec.util.methods_annotation_filter_annot_dataframe`
- **Signature**: `(dataframe: pd.DataFrame, filter_args: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_annot_dataframe2`

Filter a DataFrame based on specified filter arguments.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(dataframe: pd.DataFrame, filter_args: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_dataframe_by_cui`

Filter an annotation DataFrame based on a list of CUI codes and a specified mode.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(dataframe: pd.DataFrame, filter_list: list[int], filter_column: str='cui', mode: str='earliest', temporal: str='before', verbosity: int=0, time_column: str='updatetime')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_dataframe_by_fuzzy_terms`

Filters a DataFrame by fuzzy matching terms in a specified column.

- **Module**: `pat2vec.util.filter_methods`
- **Signature**: `(df: pd.DataFrame, filter_term_list: list[str], column_name: str='document_description', verbose: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_dataframe_by_timestamp`

Filters a DataFrame to include only rows within a specified date range.

- **Module**: `pat2vec.util.filter_dataframe_by_timestamp`
- **Signature**: `(df: pd.DataFrame, start_year: int | str | None, start_month: int | str | None, end_year: int | str | None, end_month: int | str | None, start_day: int | str | None, end_day: int | str | None, timestamp_string: str, dropna: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_dataframe_n_lists`

Filters a DataFrame to include rows where the value in a specified column

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(df: pd.DataFrame, column_name: str, n_lists: list[list[Any]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `filter_stripped_list`

Filters a list of patients to exclude those already processed.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(stripped_list: list[str], config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find`



- **Module**: `pat2vec.capabilities`
- **Signature**: `(query: str, limit: int=15)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_all_matches`

Finds all matches for a dictionary of regex patterns within a given text.

- **Module**: `pat2vec.pat2vec_search.matcher`
- **Signature**: `(text: str, patterns: dict[str, str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_cluster_neighbors`

Find documents that bridge clusters (borderline cases).

- **Module**: `pat2vec.pat2vec_clustering.clustering`
- **Signature**: `(df: pd.DataFrame, cluster_col: str='cluster', embedding_col: str='embedding', top_n: int=3)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_cluster_neighbors`

Find documents that bridge clusters (borderline cases).

- **Module**: `pat2vec.pat2vec_semantic.clustering.clustering`
- **Signature**: `(df: pd.DataFrame, cluster_col: str='cluster', embedding_col: str='embedding', top_n: int=3)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_date`

Finds and extracts date-stamped text chunks from a larger text body.

- **Module**: `pat2vec.util.clinical_note_splitter`
- **Signature**: `(txt: str, original_update_time_value: Timestamp | None=None, reg: str='Entered on -', window: int=50, verbosity: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_document_types`

Find and score documents matching specified types using semantic search.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_discovery`
- **Signature**: `(documents_df: pd.DataFrame, type_queries: dict[str, str | list[str]], text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `find_matching_labels`

Find labels whose names match text content.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_matcher`
- **Signature**: `(text: str, registry: Any, threshold: float=0.8)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `fit_calibration_models`

Fit calibration models for each query.

- **Module**: `pat2vec.pat2vec_semantic.doctype.calibrate`
- **Signature**: `(scores_dict: dict[str, np.ndarray], labels: np.ndarray)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `fuse_rule_scores`

Fuse multiple rule score arrays into a single score.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(scores_dict: dict[str, np.ndarray], weights: dict[str, float] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_age_appropriate_conditions`

Generates age-appropriate medical conditions based on specialty and age bracket.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(specialty: str, patient_age: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_age_with_demographic_weighting`

Generates age with realistic demographic distribution.

- **Module**: `pat2vec.util.dummy_data_generation.epic.patients`
- **Signature**: `(minimum_age: int=18, maximum_age: int=90)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_appointments_data`

Generates dummy data for the 'pims_apps' index.

- **Module**: `pat2vec.util.dummy_data_generation.appointments`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_appointments_data`

Generates dummy data for the 'pims_apps' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_ascribe_translog_data`

Generates dummy data for the 'ascribe_translog' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_basic_observations_data`

Generates dummy data for the 'basic_observations' index.

- **Module**: `pat2vec.util.dummy_data_generation.basic_observations`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_basic_observations_data`

Generates dummy data for the 'basic_observations' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None, test_name: str | None=None, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_basic_observations_textual_obs_data`

Generates dummy textual data for the 'basic_observations' index.

- **Module**: `pat2vec.util.dummy_data_generation.basic_observations`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_basic_observations_textual_obs_data`

Generates dummy textual data for the 'basic_observations' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_bed_data`

Generates dummy data for bed number observations with realistic clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.bed`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str]=BED_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_bed_data`

Generates dummy data for bed number observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=BED_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_bmi_data`

Generates dummy data for BMI, Weight, and Height observations with realistic statistical distributions.

- **Module**: `pat2vec.util.dummy_data_generation.observations.bmi`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str]=BMI_FIELDS, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_bmi_data`

Generates dummy data for BMI, Weight, and Height observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=BMI_FIELDS, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_clinically_coherent_spO2`

Generate a clinically coherent SpO2 value based on expected severity level.

- **Module**: `pat2vec.util.dummy_data_generation.observations.core_o2`
- **Signature**: `(baseline_severity: str='normal')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_clinically_coherent_value`

Generate a clinically coherent value for a NEWS component based on other vital signs.

- **Module**: `pat2vec.util.dummy_data_generation.observations.news`
- **Signature**: `(component: str, respiration_rate: float | None=None, heart_rate: float | None=None, temp_celsius: float | None=None, pain_score: int | None=None, avpu: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_control_list`

Generates and saves a list of control patients.

- **Module**: `pat2vec.pat2vec_pat_list.get_patient_treatment_list`
- **Signature**: `(treatment_client_id_list: list[str], treatment_control_ratio_n: int, control_list_path: str='control_list.pkl', all_epr_patient_list_path: str='none', verbosity: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_core_o2_data`

Generates dummy data for CORE_SpO2 (oxygen saturation) observations with clinically coherent patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.core_o2`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=CORE_O2_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_core_o2_data`

Generates dummy data for CORE_SpO2 (oxygen saturation) observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=CORE_O2_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_core_resus_data`

Generates dummy data for CORE_RESUS_STATUS observations with realistic clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.core_resus`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=CORE_RESUS_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_core_resus_data`

Generates dummy data for CORE_RESUS_STATUS observations with realistic clinical patterns.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=CORE_RESUS_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_covid_observations_data`

Generates dummy data for COVID-19 test observations.

- **Module**: `pat2vec.util.dummy_data_generation.covid`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, fields_list: list[str] | None=None, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_covid_observations_data`

Generates dummy data for COVID-19 test observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, fields_list: list[str] | None=None, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_date_list`

Generates a list of dates within a range, constrained by global boundaries.

- **Module**: `pat2vec.util.generate_date_list`
- **Signature**: `(start_date: datetime, years: int, months: int, days: int, time_window_interval_delta: relativedelta=relativedelta(days=1), config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_diagnostic_orders_data`

Generates dummy data for the 'diagnostic_orders' index.

- **Module**: `pat2vec.util.dummy_data_generation.orders`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_diagnostic_orders_data`

Generates dummy data for the 'diagnostic_orders' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_document_name`

Generates realistic document names based on specialty and note type.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(specialty: str, note_type: str, patient_age: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_drug_orders_data`

Generates dummy data for the 'drug_orders' index.

- **Module**: `pat2vec.util.dummy_data_generation.orders`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_drug_orders_data`

Generates dummy data for the 'drug_orders' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_elastic_schema`

Generates a complete Elasticsearch schema dictionary for an index.

- **Module**: `pat2vec.util.generate_elastic_schema`
- **Signature**: `(df: pd.DataFrame, index_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_clinical_notes_appointments_data`

Generates dummy data for the 'epic_clinical_notes_appointments' index.

- **Module**: `pat2vec.util.dummy_data_generation.epic.appointments`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_clinical_notes_appointments_data`

Generates dummy data for the 'epic_clinical_notes_appointments' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_clinical_notes_data`

Generates dummy data for the 'epic_clinical_notes' index.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, use_GPT: bool=False, patient_age_override: int | None=None, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_clinical_notes_data`

Generates dummy data for the 'epic_clinical_notes' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, use_GPT: bool=False, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_encounters_data`

Generates dummy data for the 'epic_encounters' index with realistic patterns.

- **Module**: `pat2vec.util.dummy_data_generation.epic.encounters`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_encounters_data`

Generates dummy data for the 'epic_encounters' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_imaging_reports_data`

Generates dummy data for the 'epic_imaging_reports' index with realistic clinical correlations.

- **Module**: `pat2vec.util.dummy_data_generation.epic.imaging_reports`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_imaging_reports_data`

Generates dummy data for the 'epic_imaging_reports' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_lab_results_data`

Generates dummy data for the 'epic_lab_results' index with realistic clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.epic.lab_results`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_lab_results_data`

Generates dummy data for the 'epic_lab_results' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_medical_history_data`

Generates dummy data for the 'epic_medical_history' index.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_medical_history_data`

Generates dummy data for the 'epic_medical_history' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_orders_data`

Generates dummy data for the 'epic_orders' index.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_orders_data`

Generates realistic dummy data for the 'epic_orders' index with clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.epic.orders`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_orders_data`

Generates dummy data for the 'epic_orders' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_patients_data`

Generates dummy data for the 'epic_patients' index.

- **Module**: `pat2vec.util.dummy_data_generation.epic.patients`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epic_patients_data`

Generates dummy data for the 'epic_patients' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epr_documents_data`

Generates dummy EPR document data.

- **Module**: `pat2vec.util.dummy_data_generation.epr_documents`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, use_GPT: bool=True, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epr_documents_data`

Generates dummy EPR document data.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, use_GPT: bool=True, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epr_documents_personal_data`

Generates dummy personal data for the 'epr_documents' index (demographics).

- **Module**: `pat2vec.util.dummy_data_generation.epr_documents`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_epr_documents_personal_data`

Generates dummy personal data for the 'epr_documents' index (demographics).

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_gender_population_balanced`

Generates gender with population-balanced distribution.

- **Module**: `pat2vec.util.dummy_data_generation.epic.patients`
- **Signature**: `(female_fraction: float=0.51)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_generic_note`

Generates a generic clinical note when specific templates are unavailable.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(specialty: str, note_type: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_hard_negative`

Generate a hard negative example for contrastive learning.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.training.pair_generator`
- **Signature**: `(label_def: dict[str, Any], registry: LabelRegistry)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_height_data`

Generates dummy data for Height observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=BMI_FIELDS, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_hospital_site_data`

Generates dummy data for hospital site observations with realistic patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.hospital_site`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_hospital_site_data`

Generates dummy data for hospital site observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_lab_panel`

Generates a clinically coherent panel of related lab tests.

- **Module**: `pat2vec.util.dummy_data_generation.epic.lab_results`
- **Signature**: `(category: str, num_tests: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_lab_test_name`

Generates a realistic lab test with clinical correlation patterns.

- **Module**: `pat2vec.util.dummy_data_generation.epic.lab_results`
- **Signature**: `(category: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_lab_value`

Generates a realistic lab value within clinically appropriate range.

- **Module**: `pat2vec.util.dummy_data_generation.epic.lab_results`
- **Signature**: `(test_info: dict)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_mapping_for_dataframe`

Infers Elasticsearch field mappings from a pandas DataFrame.

- **Module**: `pat2vec.util.generate_elastic_schema`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_news_data`

Generates dummy data for NEWS observations.

- **Module**: `pat2vec.util.dummy_data_generation.observations.news`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_news_data`

Generates dummy data for NEWS observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_MRC_text_data`

Generates dummy data for the 'observations' index (MRC clinical notes).

- **Module**: `pat2vec.util.dummy_data_generation.elasticsearch_population`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, use_GPT: bool=False, fields_list=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_MRC_text_data`

Generates dummy data for the 'observations' index (MRC clinical notes).

- **Module**: `pat2vec.util.dummy_data_generation.observations.textual`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, use_GPT: bool=False, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_MRC_text_data`

Generates dummy data for the 'observations' index (MRC clinical notes).

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, use_GPT: bool=False, *, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_Reports_text_data`

Generates dummy data for the 'basic_observations' index (Reports).

- **Module**: `pat2vec.util.dummy_data_generation.observations.textual`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, use_GPT: bool=False, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_Reports_text_data`

Generates dummy data for the 'basic_observations' index (Reports).

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, use_GPT: bool=False, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_data`

Generates generic observation data for the 'observations' index.

- **Module**: `pat2vec.util.dummy_data_generation.basic_observations`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, search_term: str='Test', fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_data`

Generates dummy data for the 'observations' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, search_term: str='Test', use_GPT: bool=False, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_observations_data_generic`

Generates dummy data for the 'observations' index (generic fallback).

- **Module**: `pat2vec.util.dummy_data_generation.elasticsearch_population`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, search_term: str='Test', fields_list=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_patient_timeline`

Generates a patient timeline using GPT.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(client_id_code: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_patient_timeline`

Generates a random patient timeline using a GPT-2 model.

- **Module**: `pat2vec.util.dummy_data_generation.sequence_generators`
- **Signature**: `(client_idcode: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_patient_timeline`

Generates a random patient timeline using a GPT-2 model.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(client_idcode: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_patient_timeline_faker`

Generates a fake patient timeline using the Faker library.

- **Module**: `pat2vec.util.dummy_data_generation.sequence_generators`
- **Signature**: `(client_idcode: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_patient_timeline_faker`

Generates a fake patient timeline using the Faker library.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(client_idcode: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_pie_charts`

Generates and saves pie charts of annotation distributions for each client.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(all_batch_annots: pd.DataFrame, save_plots: bool=True, types: list[str] | None=None, output_folder: str='plot_outputs_folder_piechart')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_problem_list_data`

Generates dummy data for the 'problem_list' index.

- **Module**: `pat2vec.util.dummy_data_generation.problem_list`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int=2023, global_end_month: int=12, global_start_day: int=1, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_problem_list_data`

Generates dummy data for the 'problem_list' index.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_realistic_department`

Generates a realistic hospital department based on distribution patterns.

- **Module**: `pat2vec.util.dummy_data_generation.epic.encounters`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_schema_from_cluster`

Generates index schemas (mappings and settings) from the connected Elasticsearch cluster.

- **Module**: `pat2vec.util.generate_elastic_schema`
- **Signature**: `(indices: list[str] | None=None, output_file: str='elastic_schemas.json')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_smoking_data`

Generates dummy data for smoking status observations with realistic clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.smoking`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str]=SMOKING_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_smoking_data`

Generates dummy data for smoking status observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=SMOKING_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_summary_statistics`

Generate summary statistics for document type scoring results.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_scoring`
- **Signature**: `(scored_df: pd.DataFrame, query_names: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_synthetic_clinical_note`

Generates a synthetic clinical note with varied mentions for annotation testing.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(client_idcode: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid`

Generates a UUID-like string with a given prefix.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(prefix: str, length: int=7)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid`

Generates a UUID-like string with a given prefix.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(prefix: str, length: int=7)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid_list`

Generates a list of n UUID-like strings.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(n: int, prefix: str, length: int=7)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid_list`

Generates a list of UUIDs with optional prefix.

- **Module**: `pat2vec.util.dummy_data_generation.sequence_generators`
- **Signature**: `(n: int, prefix: str='', length: int=7)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid_list`

Generates a list of n UUID-like strings.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(n: int, prefix: str, length: int=7)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_uuid_string`

Generate a deterministic UUID-like string using seeded RNG.

- **Module**: `pat2vec.util.dummy_data_generation.observations.bmi`
- **Signature**: `(seed_val)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_vte_data`

Generates dummy data for VTE status observations with realistic clinical patterns.

- **Module**: `pat2vec.util.dummy_data_generation.observations.vte_status`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_end_year: int, global_end_month: int, global_start_day: int=1, global_end_day: int=31, fields_list: list[str]=VTE_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_vte_data`

Generates dummy data for VTE status observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=VTE_FIELDS)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `generate_weight_data`

Generates dummy data for Weight observations.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(num_rows: int, entered_list: list[str], global_start_year: int, global_start_month: int, global_start_day: int=1, global_end_year: int=2023, global_end_month: int=12, global_end_day: int=31, fields_list: list[str]=BMI_FIELDS, base_date: datetime | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `group_images_by_suffix`

Groups image files in a folder based on their filename suffix.

- **Module**: `pat2vec.util.presentation_methods`
- **Signature**: `(folder_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `guess_datetime_columns`

Guesses which columns in a DataFrame are datetime columns.

- **Module**: `pat2vec.util.elasticsearch_methods`
- **Signature**: `(df: pd.DataFrame, threshold: float=0.5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `halt_if_production_credentials`

Check if credentials might point to a REAL/production Elasticsearch cluster.

- **Module**: `pat2vec.util.testing_helpers`
- **Signature**: `(credentials_path: str | None=None, testing_mode: bool | None=None, config_obj: object | None=None, cs_object: object | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `handle_inconsistent_dtypes`

Handles inconsistent data types in a DataFrame's columns.

- **Module**: `pat2vec.util.elasticsearch_methods`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `health_endpoint`

Generate comprehensive health check response for API endpoints.

- **Module**: `pat2vec.util.health_check`
- **Signature**: `(es_client: Any | None=None, db_connection_string: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `hybrid_search_fusion`

Convenience function for merging and ranking multiple search results.

- **Module**: `pat2vec.pat2vec_semantic.searching.hybrid_ranking`
- **Signature**: `(*results_dfs: pd.DataFrame, method: str='rrf', weights: dict[str, float] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `import_labels`

Import labels from labeling session.

- **Module**: `pat2vec.pat2vec_semantic.doctype.calibrate`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `impute_dataframe`

Imputes missing numeric values in a DataFrame based on patient ID and temporal order.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, verbose: bool=True, datetime_column: str='datetime', patient_column: str='client_idcode', forward: bool=True, backward: bool=True, mean_impute: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `impute_datetime`

Imputes missing datetime values based on temporal order within patient groups.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, datetime_column: str='datetime', patient_column: str='client_idcode', forward: bool=True, backward: bool=True, mean_impute: bool=True, verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `infer_coarse_label`

Infer the coarse category from a fine-grained label.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.label_normalizer`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `ingest_data_to_elasticsearch`

Ingests data from a DataFrame into Elasticsearch with error handling.

- **Module**: `pat2vec.util.elasticsearch_methods`
- **Signature**: `(temp_df: pd.DataFrame, index_name: str, index_mapping: dict[str, Any] | None=None, replace_index: bool=False, es_client: Elasticsearch | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `initialize_cogstack_client`

Initializes the global CogStack Elasticsearch client instance.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(config_obj=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `initialize_existing_patient_state_batch`

Initialize processing state for existing patients in bulk.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_ids: list[str], feature_types: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `integrate_document_types_and_families`

Combine supervised classification and unsupervised clustering.

- **Module**: `pat2vec.pat2vec_semantic.searching.document_type_discovery`
- **Signature**: `(documents_df: pd.DataFrame, type_queries: dict[str, str | list[str]], text_column: str='body_analysed')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `is_safe_host`

True for loopback/private IPs, known local names, and our own test container.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(h: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `isotonic_calibration`

Fit isotonic regression for score calibration.

- **Module**: `pat2vec.pat2vec_semantic.doctype.calibrate`
- **Signature**: `(scores: np.ndarray, labels: np.ndarray)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_drug_treatment_search`

Iteratively searches for drug records and saves them to a CSV file.

- **Module**: `pat2vec.util.pre_get_drug_treatment_docs`
- **Signature**: `(pat2vec_obj: Any, search_terms: list[str], output_file_path: str, verbose: int=0, all_fields: bool=False, column_fields_to_match: list[str] | None=None, drop_duplicates: bool=True, overwrite: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy`

Iteratively searches for EPR documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=False, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_diagnostics`

Iteratively searches for diagnostic order documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_drugs`

Iteratively searches for drug order documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes`

Iteratively searches for Epic clinical notes documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_clinical_notes_appointments`

Iteratively searches for Epic clinical notes appointments documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_encounters`

Iteratively searches for Epic encounters documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='activity_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_imaging_reports`

Iteratively searches for Epic imaging reports documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_lab_results`

Iteratively searches for Epic lab results documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_medical_history`

Iteratively searches for Epic medical history documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_epic_orders`

Iteratively searches for Epic orders documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='document_PatientDurableKey', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_mct`

Iteratively searches for MCT documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_obs`

Iteratively searches the general 'observations' index for multiple terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_reports`

Iteratively searches for reports documents matching multiple search terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `iterative_multi_term_cohort_searcher_no_terms_fuzzy_textual_obs`

Iteratively searches for textual observations matching multiple terms.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(terms_list: list[str], treatment_doc_filename: str, start_year: str, start_month: str, start_day: str, end_year: str, end_month: str, end_day: str, append: bool=True, debug: bool=True, uuid_column_name: str='client_idcode', bloods_time_field: str='basicobs_entered', additional_filters: list[str] | None=None, all_fields: bool=False, method: str='fuzzy', fuzzy: int=2, slop: int=1, testing: bool=False, testing_elastic: bool=False, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `jaccard_similarity`

Compute Jaccard similarity between two sets.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(set_a: set[str], set_b: set[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `join_docs_to_annots`

Merge two DataFrames based on the 'document_guid' column.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(annots_df: pd.DataFrame, docs_temp: pd.DataFrame, drop_duplicates: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `join_icd10_OPC4S_codes_to_annot`

Joins ICD-10 and OPCS-4 codes to an annotation DataFrame.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(df: pd.DataFrame, inner: bool=False, file_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `join_icd10_codes_to_annot`

Joins ICD-10 codes to an annotation DataFrame.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(df: pd.DataFrame, inner: bool=False, file_path: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `json_to_dataframe`

Drop-in replacement: one row per MedCAT entity, built with one DataFrame.

- **Module**: `pat2vec.util.methods_annotation_json_to_dataframe`
- **Signature**: `(json_data: dict[str, Any], doc: pd.Series, current_pat_client_id_code: str, full_doc: bool=False, window: int=300, text_column: str='body_analysed', time_column: str='updatetime', guid_column: str='document_guid', include_text_sample: bool=False, testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `json_to_rows`

Return one plain tuple per entity. No DataFrame is built here.

- **Module**: `pat2vec.util.methods_annotation_json_to_dataframe`
- **Signature**: `(json_data: dict[str, Any], doc: pd.Series, current_pat_client_id_code: str, full_doc: bool=False, window: int=300, text_column: str='body_analysed', time_column: str='updatetime', guid_column: str='document_guid', include_text_sample: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `list_all`



- **Module**: `pat2vec.capabilities`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `list_chunker`

Splits a list into smaller chunks of up to 10,000 elements.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(entered_list: list[Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `list_dir_wrapper`

Lists the contents of a directory, either locally or remotely via SFTP.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_classifier_model`

Load ModernBERT zero-shot classification pipeline.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.models.model_loader`
- **Signature**: `(model_name: str=MODEL_NAME, cache_dir: str | Path | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_config_from_dict`

Create RetrievalConfig from dictionary (e.g., loaded from JSON/YAML).

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Signature**: `(config_dict: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_embedding_model`

Convenience function to create configured ModelLoader instance.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.model_loader`
- **Signature**: `(model_name: str | None=None, force_cpu: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_indexing_config_from_dict`

Create IndexingConfig from dictionary.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Signature**: `(config_dict: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_labels_from_json`

Load label definitions from JSON file.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader`
- **Signature**: `(filepath: str | Path)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_merged_batch_documents`

Load documents from pat2vec merged batch output.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.integration`
- **Signature**: `(csv_path: str | Path, text_column: str='body_analysed', label_column: str='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_merged_epr_mct_annots`

Loads merged EPR and MCT annotations.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(config_obj: Any, all_pat_list: list[str], nrows: int | None=None, deduplicate: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_ollama_config`

Load Ollama configuration from .env file.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.config`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_result_json`

Load previously exported orchestration result from JSON file.

- **Module**: `pat2vec.orchestration`
- **Signature**: `(output_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_standard_labels`

Load standard medical document label definitions.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `load_training_config_from_dict`

Create TrainingConfig from dictionary.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Signature**: `(config_dict: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `log_and_continue`

Decorator to catch errors and continue execution with logging.

- **Module**: `pat2vec.util.error_handling`
- **Signature**: `(decorated_func: Callable | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.capabilities`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`

Main entry point for CLI.

- **Module**: `pat2vec.joint_distribution_generator.cli.cli`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.cluster_llm_label_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_classification_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_finetune_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main`



- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_finetune_benchmark`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `main_batch`

Orchestrates the feature extraction process for a single patient within a specific time window.

- **Module**: `pat2vec.pat2vec_main_methods.main_batch`
- **Signature**: `(current_pat_client_id_code, target_date_range, batches=None, config_obj=None, stripped_list_start=None, t=None, cohort_searcher_with_terms_and_search=None, cat=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `manually_label_annotation_df`

Interactively labels an annotation DataFrame.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(df: pd.DataFrame, file_path: str='human_labels.csv', confirmatory: bool=False, verbose: bool=False, filter_codes_list: list[list[str]] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `mark_patient_completed`

Mark all feature types as completed for a patient.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_id: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `mark_unclassified_documents`

Mark documents as unclassified when no query scores meet threshold.

- **Module**: `pat2vec.pat2vec_semantic.doctype.pipeline`
- **Signature**: `(scored_df: pd.DataFrame, query_names: list[str], threshold: float=0.5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `match_sections_to_requirements`

Match extracted sections against query-derived requirements.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_classify`
- **Signature**: `(sections: dict[str, str], query_name: str, definition: str='', aliases: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `match_terms_in_text`

Finds whole word, case-insensitive matches of a list of terms within a given text.

- **Module**: `pat2vec.pat2vec_search.matcher`
- **Signature**: `(text: str, terms: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `matcher`

Matches lab results to a template DataFrame based on the nearest date.

- **Module**: `pat2vec.pat2vec_search.matcher`
- **Signature**: `(data_template_df: pd.DataFrame, lab_results_df: pd.DataFrame, source_patid_colname: str, source_date_colname: str, result_date_colname: str, result_testname: str, result_resultname: str, before: int, after: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `maybe_nan`

Returns a value or NaN based on a probability.

- **Module**: `pat2vec.util.dummy_data_generation.generator_helpers`
- **Signature**: `(value: Any, probability: float=0.2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `maybe_nan`

Returns a value or NaN based on a probability.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(value: Any, probability: float=0.2)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `mean_impute_dataframe`

Splits data, imputes missing numeric values with the mean, and recombines.

- **Module**: `pat2vec.util.impute_data_for_pipe`
- **Signature**: `(data: pd.DataFrame, y_vars: str | list[str], test_size: float=0.25, val_size: float=0.25, random_state: int=1, seed: int=1234)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `medcat_trainer_export_to_df`

Converts a MedCATTrainer export JSON file to a pandas DataFrame.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(file_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_appointments_csv`

Merge all appointments data from database and raise ValueError if empty.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_ascribe_translog_csv`

Merge all ascribe translog data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_bed_csv`

Merge all bed location data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_bloods_csv`

Builds a merged CSV file of bloods data from patient batch files or database.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_bmi_csv`

Merge all BMI data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_core_02_csv`

Merge all core oxygen saturation data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_core_resus_csv`

Merge all resuscitation status data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_covid_csv`

Merge all COVID data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_demographics_csv`

Merge all demographics data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_diagnostics_csv`

Merge all diagnostics data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_drugs_csv`

Merge all drugs data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_clinical_notes_appointments_csv`

Merge all Epic clinical notes appointments data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_clinical_notes_csv`

Merge all Epic clinical notes data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_encounters_csv`

Merge all Epic encounters data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_imaging_reports_csv`

Merge all Epic imaging reports data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_lab_results_csv`

Merge all Epic lab results data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_medical_history_csv`

Merge all Epic medical history data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_orders_csv`

Merge all Epic orders data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_epic_patients_csv`

Merge all Epic patient demographic data that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_height_csv`

Merge all height data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_hosp_site_csv`

Merge all hospital site data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_news_csv`

Merge all NEWS data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_reports_csv`

Merge all reports data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_similar_labels`

Remove duplicate or similar labels from list.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_matcher`
- **Signature**: `(labels: list[str], registry: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_smoking_csv`

Merge all smoking status data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_textual_obs_csv`

Merge all textual observations data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_vte_status_csv`

Merge all VTE status data.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `merge_weight_csv`

Merge all weight data (files or DB) that match the patient list.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(all_pat_list: list[str], config_obj: Any, overwrite: bool=False, chunk_size: int=500)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `migrate`

Apply pending database migrations.

- **Module**: `pat2vec.cli`
- **Signature**: `(engine_url: str | None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `migrate_config_to_schema`

Migrate an existing config_class instance to the new schema.

- **Module**: `pat2vec.util.config_schema`
- **Signature**: `(config_instance)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `migrate_csv_to_db`

Migrates data from CSV files (file-based backend) to the Database backend..

- **Module**: `pat2vec.util.migrate_to_db`
- **Signature**: `(config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `missing_percentage_df`

Calculates missing percentage per column.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(dataframe: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `mode_to_flags`

Convert DeploymentMode back to flag dictionary.

- **Module**: `pat2vec.util.config_enums`
- **Signature**: `(mode: DeploymentMode)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df`

Processes MedCAT annotations for a batch of documents, creating and saving a DataFrame (file or DB).

- **Module**: `pat2vec.util.methods_annotation_multi_annots_to_df`
- **Signature**: `(current_pat_client_idcode: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='body_analysed', time_column: str='updatetime', guid_column: str='document_guid', include_text_sample: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_clinical_notes`

Converts MedCAT annotations for Epic clinical notes to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_Content', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_clinical_notes_appointments`

Converts MedCAT annotations for Epic clinical notes appointments to a DataFrame and saves it.

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_Content', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_imaging_reports`

Converts MedCAT annotations for Epic imaging reports to a DataFrame and saves it.

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_Content', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_lab_results`

Converts MedCAT annotations for Epic lab results to a DataFrame and saves it.

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_LabComponentValue', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_medical_history`

Converts MedCAT annotations for Epic medical history to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_Comment', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epic_orders`

Converts MedCAT annotations for Epic orders to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='document_Content', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='id', testing: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_epr_docs`

Converts MedCAT annotations for EPR documents to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='body_analysed', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='document_guid')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_mct`

Converts MedCAT annotations for MCT documents to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='observation_valuetext_analysed', time_column: str='observationdocument_recordeddtm', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='observation_guid')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_reports`

Converts MedCAT annotations for reports to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='body_analysed', time_column: str='updatetime', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='basicobs_guid')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `multi_annots_to_df_textual_obs`

Converts MedCAT annotations for textual observations to a DataFrame and saves it (file or DB).

- **Module**: `pat2vec.util.methods_annotation`
- **Signature**: `(current_pat_client_id_code: str, pat_batch: pd.DataFrame, multi_annots: list[dict[str, Any]], config_obj: Any, t: Any, text_column: str='textualObs', time_column: str='basicobs_entered', include_text_sample: bool=False, full_doc: bool=False, guid_column: str='basicobs_guid')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `nearest`

Finds the nearest date and its corresponding value within a time range.

- **Module**: `pat2vec.pat2vec_search.nearest`
- **Signature**: `(date: datetime, lookup_dates_and_values: pd.DataFrame, date_col: str, value_col: str, max_time_before: timedelta=timedelta(weeks=6), max_time_after: timedelta=timedelta(weeks=50))`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_datetime_column`

Convert timezone-aware datetimes to UTC-naive strings for SQLite compatibility.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(series: pd.Series)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.cluster_llm_label_benchmark`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_classification_benchmark`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_benchmark`
- **Signature**: `(desc)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_finetune_benchmark`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_benchmark`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_finetune_benchmark`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical coarse-level forms.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.label_normalizer`
- **Signature**: `(desc: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_document_description`

Normalize document descriptions to canonical forms.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.preprocessing`
- **Signature**: `(desc)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_label_name`

Normalize label name for comparison.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_matcher`
- **Signature**: `(name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_labels_in_dataframe`

Normalize all labels in a DataFrame column.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.label_normalizer`
- **Signature**: `(df: pd.DataFrame, column: str='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_scores_percentile`

Normalize scores using percentile-based scaling.

- **Module**: `pat2vec.pat2vec_semantic.doctype.embed`
- **Signature**: `(scores: np.ndarray, q_low: float=5.0, q_high: float=95.0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_whitespace`

Normalize whitespace in text (collapse spaces, trim).

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `normalize_whitespace`

Normalize whitespace in text.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.preprocessing`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `optimize_dtypes`

Downcasts numeric columns to save memory.

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `parse_medcat_trainer_project_json`

Parses a MedCAT trainer project JSON into a structured DataFrame.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(json_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `parse_meta_anns`

Parse Time / Presence / Subject(/Experiencer) meta-annotations.

- **Module**: `pat2vec.util.methods_annotation_json_to_dataframe`
- **Signature**: `(meta_anns: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `populate_elastic_with_dummy_data`

Generates dummy data and ingests it into Elasticsearch.

- **Module**: `pat2vec.util.dummy_data_generation.elasticsearch_population`
- **Signature**: `(config_obj: Any, n_patients: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `populate_elastic_with_dummy_data`

Generates dummy data and ingests it into Elasticsearch.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(config_obj: Any, n_patients: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `predict_with_custom_threshold`

Apply custom thresholds to generate binary predictions.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(scores: np.ndarray, threshold: float | dict[str, float], query_names: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prefetch_batches`

Prefetches and processes patient data batches with progress tracking.

- **Module**: `pat2vec.patvec_get_batch_methods.get_prefetch_batches`
- **Signature**: `(pat2vec_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prepare_drug_datetime`

Prepares datetime information for drug orders.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_drugs`
- **Signature**: `(drug_data: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prepare_hospital_site_data`

Filter to valid CORE_HospitalSite records and drop rows with missing values.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_hosp_site`
- **Signature**: `(raw_data: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prepare_smoking_data`

Keeps only CORE_SmokingStatus rows that have a status value.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_smoking`
- **Signature**: `(raw_data: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prepare_training_pairs`

Prepare positive training pairs from documents by class.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_finetune_benchmark`
- **Signature**: `(df: pd.DataFrame, text_column: str='body_analysed', label_column: str='document_description', max_pairs_per_class: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `prepare_vte_data`

Keeps only the CORE_VTE_STATUS rows.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_vte_status`
- **Signature**: `(raw_data: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `preprocess_description`

Normalize document description/title.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(description: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_comprehensive_validation`

Print comprehensive validation results.

- **Module**: `pat2vec.joint_distribution_generator.validation.comprehensive`
- **Signature**: `(results: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_correlation_comparison`

Print correlation comparison results.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(correlation_results: dict[str, Any], show_matrix: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_evaluation_report`

Format evaluation results as a human-readable report.

- **Module**: `pat2vec.pat2vec_semantic.doctype.evaluate`
- **Signature**: `(evaluation_results: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_fidelity_evaluation`

Print distribution fidelity evaluation.

- **Module**: `pat2vec.joint_distribution_generator.validation.correlation_comparison`
- **Signature**: `(fidelity_results: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_index_config_summary`

Print a human-readable summary of all index configurations.

- **Module**: `pat2vec.util.elasticsearch_index_config`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_marginal_comparison`

Print marginal comparison results in a readable format.

- **Module**: `pat2vec.joint_distribution_generator.validation.marginal_comparison`
- **Signature**: `(comparison_results: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_per_patient_comparison`

Print per-patient comparison results.

- **Module**: `pat2vec.joint_distribution_generator.validation.per_patient_comparison`
- **Signature**: `(comparison_results: dict[str, Any], show_detailed_patients: int=5)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `print_version`



- **Module**: `pat2vec.cli`
- **Signature**: `(ctx: click.Context, param: click.Parameter, value: bool)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `process_chunk`

Processes a chunk of CSV files, concatenating their data into a dictionary.

- **Module**: `pat2vec.util.post_processing_utils`
- **Signature**: `(args: tuple)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `process_csv_files`

Concatenates multiple CSV files from a directory into a single file.

- **Module**: `pat2vec.util.post_processing_process_csv_files`
- **Signature**: `(input_path: str, out_folder: str='outputs', output_filename_suffix: str='concatenated_output', part_size: int=336, sample_size: int | str | None=None, append_timestamp_column: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `process_csv_files_multi`

Concatenates multiple CSV files using multiprocessing.

- **Module**: `pat2vec.util.post_processing_process_csv_files`
- **Signature**: `(input_path: str, out_folder: str='outputs', output_filename_suffix: str='concatenated_output', part_size: int=336, sample_size: int | str | None=None, append_timestamp_column: bool=False, n_proc: int | str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `process_demographics_data`

Reduce demographics data to the most recent record per patient.

- **Module**: `pat2vec.pat2vec_get_methods.get_method_demo`
- **Signature**: `(demo_dataframe: pd.DataFrame, patlist: list[str], time_field: str=_DEFAULT_TIME_FIELD)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `process_requirements`

Processes requirements one by one to find incompatibilities.

- **Module**: `pat2vec.util.compile_requirements`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `produce_filtered_annotation_dataframe`

Filter annotation dataframe based on specified criteria.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(cui_filter: bool=False, meta_annot_filter: bool=False, pat_list: list[str] | None=None, config_obj: Any | None=None, filter_custom_args: dict[str, Any] | None=None, cui_code_list: list[int] | None=None, mct: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `pull_and_write`

Pull data from elasticsearch and write to a file.

- **Module**: `pat2vec.pat2vec_search.search_multiprocess`
- **Signature**: `(index_name, fields_list, term_name, entered_list, search_string)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `pylist2searchlist`

Converts a Python list into an Elasticsearch OR-separated search string.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(list_name: list[str], output_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `random_sample`

Selects a random sample of entities from a pickled dictionary.

- **Module**: `pat2vec.util.get_dummy_data_medcat_annotation`
- **Signature**: `(pickled_dict: dict[str, Any], sample_size: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `read_csv_wrapper`

Reads CSV data from a file, handling both local and remote paths.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `read_remote`

Reads a remote CSV file via SFTP and returns a pandas DataFrame.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `read_test_data`

Reads data from a CSV file into a pandas DataFrame.

- **Module**: `pat2vec.util.testing_helpers`
- **Signature**: `(file_path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `recreate_json`

Converts an exported MedCAT trainer DataFrame back to a training JSON.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(df: pd.DataFrame, output_file: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `regex_pattern_classification`

Creates binary flags for pattern presence/absence.

- **Module**: `pat2vec.util.methods_annotation_regex`
- **Signature**: `(df: pd.DataFrame, terms: list[str], text_column: str='body_analysed', threshold: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `register_pandas_filters`

Register pandas DataFrame accessor for natural filter syntax.

- **Module**: `pat2vec.pat2vec_semantic.searching.filters`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `register_standard_query`

Register a standard query for reuse.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `(query: DocTypeQuery)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `remap_basicobs_to_description`

Remap basicobs_itemname_analysed columns to document_description if empty.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_benchmark`
- **Signature**: `(df, description_column='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `remove_file_from_paths`

Removes patient-specific data from various predefined project paths or database tables.

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(current_pat_idcode: str, project_name: str='new_project', verbosity: int=0, config_obj: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `replace_condition_in_template`

Replaces placeholder conditions in a template with realistic medical terms.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `(template: str, condition: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `resolve_label_from_text`

Try to match document text to a known label.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_matcher`
- **Signature**: `(text: str, registry: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_by_document_type`

Retrieve documents matching a document type description.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.retriever`
- **Signature**: `(document_type_description: str, indexer: DocumentIndexer, top_k: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_pat_annotations`

Concatenates EPR and MCT annotation data for a single patient.

- **Module**: `pat2vec.util.methods_post_get`
- **Signature**: `(current_pat_client_idcode: str, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_pat_annots_mct_epr`

Retrieves and merges annotation data for a single patient from multiple sources (files or database).

- **Module**: `pat2vec.util.post_processing_annotations`
- **Signature**: `(client_idcode: str, config_obj: Any, columns_epr: list[str] | None=None, columns_mct: list[str] | None=None, columns_to: list[str] | None=None, columns_report: list[str] | None=None, columns_epic_imaging_reports: list[str] | None=None, columns_epic_medical_history: list[str] | None=None, columns_epic_orders: list[str] | None=None, columns_epic_clinical_notes: list[str] | None=None, columns_epic_clinical_notes_appointments: list[str] | None=None, columns_epic_lab_results: list[str] | None=None, merge_columns: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_pat_bloods`

Retrieve bloods data for the given client_idcode (from file or DB).

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(client_idcode: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_pat_docs_mct_epr`

Retrieves and merges document data for a patient from multiple sources (file or DB).

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(client_idcode: str, config_obj: Any, columns_epr: list[str] | None=None, columns_mct: list[str] | None=None, columns_to: list[str] | None=None, columns_report: list[str] | None=None, columns_epic_imaging_reports: list[str] | None=None, columns_epic_medical_history: list[str] | None=None, columns_epic_clinical_notes: list[str] | None=None, columns_epic_clinical_notes_appointments: list[str] | None=None, columns_epic_orders: list[str] | None=None, columns_epic_lab_results: list[str] | None=None, merge_columns: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_pat_epr_docs`

Retrieve EPR documents data for the given client_idcode (from file or DB).

- **Module**: `pat2vec.util.post_processing_build_methods`
- **Signature**: `(client_idcode: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_patient_data`

Retrieves patient data based on data type and storage backend configuration.

- **Module**: `pat2vec.util.retrieve_data`
- **Signature**: `(client_idcode: str, data_type: str, config_obj: Any, cohort_searcher_with_terms_and_search: Any | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retrieve_similar_documents`

Convenience function for semantic document retrieval.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.retriever`
- **Signature**: `(query: str, indexer: DocumentIndexer, top_k: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `retry_with_exponential_backoff`

Decorator for retrying operations with exponential backoff.

- **Module**: `pat2vec.util.error_handling`
- **Signature**: `(max_retries: int=3, base_delay: float=1.0, max_delay: float=60.0, jitter: bool=True, retryable_exceptions: tuple[type[Exception], ...]=(ExternalServiceError, TimeoutError))`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `route_to_judge`

Determine which documents should be routed to the LLM judge.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rerank`
- **Signature**: `(df: pd.DataFrame, fused_scores: list[float] | tuple[float, ...], low_threshold: float=0.25, high_threshold: float=0.75)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `rows_to_dataframe`

Build the DataFrame once from tuples (empty frame if no rows).

- **Module**: `pat2vec.util.methods_annotation_json_to_dataframe`
- **Signature**: `(rows: Iterable[tuple], time_column: str='updatetime', guid_column: str='document_guid')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run`

Execute a feature extraction workflow from a configuration file.

- **Module**: `pat2vec.cli`
- **Signature**: `(config: str, output: str | None, quiet: bool)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_batch`

Process multiple patient batches sequentially with aggregated results.

- **Module**: `pat2vec.orchestration`
- **Signature**: `(config_obj: Any, patient_batches: list[list[str]])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_battery_from_pat2vec`

Run semantic battery starting from pat2vec patient list.

- **Module**: `pat2vec.pat2vec_semantic.run_battery`
- **Signature**: `(all_patient_list: list[Any], config_obj: Any, queries: list[str], overwrite_merged: bool=False, **kwargs: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_cluster_llm_label_benchmark`

Run cluster-based LLM document labelling benchmark.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.cluster_llm_label_benchmark`
- **Signature**: `(csv_path: str | Path, output_path: str | Path='/tmp/cluster_labeller_results.json', text_column: str='body_analysed', description_column: str='document_description', n_clusters: int | None=None, use_llm: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_document_classification_benchmark`

Run document classification benchmark on synthetic data.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_classification_benchmark`
- **Signature**: `(csv_path: str | Path, output_path: str | Path='/tmp/document_classification_results.json', text_column: str='body_analysed', description_column: str='document_description', test_size: float=0.2, random_state: int=42, n_selected_labels: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_generate_patient_timeline_and_append`

Generates and appends dummy patient timelines to a CSV file.

- **Module**: `pat2vec.util.dummy_data_generation.sequence_generators`
- **Signature**: `(n: int=10, output_path: str=os.path.join('test_files', 'dummy_timeline.csv'))`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_generate_patient_timeline_and_append`

Generates and appends dummy patient timelines to a CSV file.

- **Module**: `pat2vec.util.get_dummy_data_cohort_searcher`
- **Signature**: `(n: int=10, output_path: str=os.path.join('test_files', 'dummy_timeline.csv'))`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_migrations`

Run all pending migrations.

- **Module**: `pat2vec.util.database_migrations`
- **Signature**: `(engine_url: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_modernbert_benchmark`

Run ModernBERT document classification benchmark on synthetic data.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_benchmark`
- **Signature**: `(csv_path: str | Path, output_path: str | Path=Path(__file__).resolve().parent / 'modernbert_results.json', text_column: str='body_analysed', description_column: str='document_description', test_size: float=0.2, random_state: int=42, n_selected_labels: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_modernbert_finetune_benchmark`

Run ModernBERT fine-tuning benchmark on synthetic data.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.modernbert_finetune_benchmark`
- **Signature**: `(csv_path: str | Path, output_path: str | Path='/tmp/fine_tuning_results.json', text_column: str='body_analysed', description_column: str='document_description', test_size: float=0.2, random_state: int=42, n_selected_labels: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_pat2vec`

Run pat2vec feature extraction with structured output for orchestration integration.

- **Module**: `pat2vec.orchestration`
- **Signature**: `(config_obj: Any, patient_subset: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_pip_compile`

Runs pip-compile on requirements.in.

- **Module**: `pat2vec.util.compile_requirements`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_retrieval_finetune_benchmark`

Run document retrieval fine-tuning benchmark.

- **Module**: `pat2vec.pat2vec_semantic.benchmarks.document_retrieval_finetune_benchmark`
- **Signature**: `(csv_path: str | Path, output_path: str | Path='/tmp/retrieval_finetune_results.json', text_column: str='body_analysed', description_column: str='document_description', num_epochs: int=2, batch_size: int=4, max_pairs_per_class: int=10)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `run_semantic_battery`

Run semantic methods on merged epr_mct dataframe, attaching results as columns.

- **Module**: `pat2vec.pat2vec_semantic.run_battery`
- **Signature**: `(df: pd.DataFrame, queries: list[str], text_column: str='body_analysed', model_name: str='all-MiniLM-L6-v2', enable_kmeans: bool=True, kmeans_clusters: int | None=10, enable_hdbscan: bool=False, enable_llm_classification: bool=False, llm_ollama_url: str='http://localhost:11434', llm_ollama_model: str='gemma2:latest')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `safe_file_read`

Get a safe file path for reading.

- **Module**: `pat2vec.util.path_safety`
- **Signature**: `(base: str | Path, *paths: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `safe_file_write`

Get a safe file path for writing.

- **Module**: `pat2vec.util.path_safety`
- **Signature**: `(base: str | Path, *paths: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `safe_path_join`

Join paths safely to prevent directory traversal attacks.

- **Module**: `pat2vec.util.path_safety`
- **Signature**: `(base: str | Path, *paths: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `sample_by_terms`

Randomly samples rows from a DataFrame based on fuzzy matching of terms.

- **Module**: `pat2vec.util.post_processing_medcat`
- **Signature**: `(df: pd.DataFrame, column: str, term_groups: list[list[str]], min_samples_per_term: int, total_sample_size: int, threshold: int=75)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `sanitize_for_path`

Sanitizes a string to be safe for use in a file/directory path.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(text: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `sanitize_hospital_ids`

Sanitizes a list of hospital IDs by converting them to uppercase.

- **Module**: `pat2vec.pat2vec_pat_list.get_patient_treatment_list`
- **Signature**: `(hospital_ids: list[str], config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_annotations_to_db`

Saves an annotation batch for a patient to the database.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(df: pd.DataFrame, patient_id: str, table_name: str, config_obj: Any, id_column: str='client_idcode')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_config_to_dict`

Convert RetrievalConfig to dictionary for serialization.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.config`
- **Signature**: `(config: RetrievalConfig)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_group`

Saves a single patient's data group to a CSV file.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(client_idcode_group: tuple[str, pd.DataFrame], save_folder: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_labels_to_json`

Save label definitions to JSON file.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.taxonomy.label_loader`
- **Signature**: `(labels: list[dict[str, Any]], filepath: str | Path)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_missing_percentage`

Calculates and saves the percentage of missing values for each column.

- **Module**: `pat2vec.util.impute_data_for_pipe`
- **Signature**: `(df: pd.DataFrame, output_file: str='percent_missing.pkl')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_missing_values_pickle`

Calculates missing percentage and saves as a pickle.

- **Module**: `pat2vec.util.post_processing_dataframe`
- **Signature**: `(df: pd.DataFrame, out_file_path: str, overwrite: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_patient_features`

Saves the feature vector(s) for a single patient to the configured backend.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(features_df: pd.DataFrame, patient_id: str, config_obj: Any, overwrite: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `save_raw_patient_batch`

Saves a raw data batch for a patient to the database.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(df: pd.DataFrame, patient_id: str, table_name: str, config_obj: Any, id_column: str='client_idcode', anonymize_before_save: bool=False, model_path: str | Path | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_custom_patterns`

Score documents based on user-defined regex patterns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.textual_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, custom_patterns: dict[str, list[str]] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_document_metadata`

Score documents based on document description/metadata patterns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.document_type_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, desc_col: str='document_description')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_document_type_headers`

Score documents based on document type header overlap with query.

- **Module**: `pat2vec.pat2vec_semantic.doctype.document_type_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, aliases: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_ngram_fuzzy`

Score documents using fuzzy n-gram matching (partial word matches).

- **Module**: `pat2vec.pat2vec_semantic.doctype.ngram_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None, config: dict[str, Any] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_ngram_patterns`

Score documents based on n-gram pattern matching.

- **Module**: `pat2vec.pat2vec_semantic.doctype.ngram_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None, config: dict[str, Any] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_report_format`

Score documents based on report format structure.

- **Module**: `pat2vec.pat2vec_semantic.doctype.document_type_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_section_consistency`

Score documents based on section header consistency.

- **Module**: `pat2vec.pat2vec_semantic.doctype.textual_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None, custom_patterns: dict[str, list[str]] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_section_coverage`

Score documents based on coverage of expected sections.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None, config: dict[str, Any] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_section_patterns`

Score documents based on section header detection.

- **Module**: `pat2vec.pat2vec_semantic.doctype.section_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, definition: str='', aliases: list[str] | None=None, config: dict[str, Any] | None=None, custom_sections: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_by_temporal_density`

Score documents based on temporal marker density.

- **Module**: `pat2vec.pat2vec_semantic.doctype.textual_patterns`
- **Signature**: `(df: pd.DataFrame, query_name: str, date_patterns: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_description_patterns`

Score documents based on description regex patterns.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(df: pd.DataFrame, query_name: str, desc_col: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `score_text_cues`

Score documents based on text cue matches.

- **Module**: `pat2vec.pat2vec_semantic.doctype.rules`
- **Signature**: `(df: pd.DataFrame, query_name: str, text_col: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `select_note_type_by_distribution`

Selects a note type based on realistic documentation distribution.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `select_specialty_by_distribution`

Selects a medical specialty based on realistic distribution.

- **Module**: `pat2vec.util.dummy_data_generation.epic.clinical_notes`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `set_best_gpu`

Selects the best available GPU based on free memory.

- **Module**: `pat2vec.util.get_best_gpu`
- **Signature**: `(gpu_mem_threshold: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `set_index_safe_wrapper`

Safely attempts to set the DataFrame index to 'id', ignoring errors.

- **Module**: `pat2vec.pat2vec_search.cogstack_search_methods`
- **Signature**: `(df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `set_processing_state`

Set the processing state for a patient/feature combination.

- **Module**: `pat2vec.util.processing_state`
- **Signature**: `(engine: Engine, patient_id: str, feature_type: str, status: str, started_at: datetime | None=None, completed_at: datetime | None=None, error_message: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `setup`

Interactive setup wizard for pat2vec configuration.

- **Module**: `pat2vec.cli`
- **Signature**: `(path: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `setup_logger`

Sets up a logger that writes to a file and the console.

- **Module**: `pat2vec.util.logger_setup`
- **Signature**: `(log_level: str='INFO', logs_dir: str='logs', verbose: bool=False)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `setup_logging`

Configure structured logging for pat2vec.

- **Module**: `pat2vec.util.logging`
- **Signature**: `(name: str='pat2vec', log_level: str | None=None, log_dir: Path | None=None, max_bytes: int | None=None, backup_count: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `setup_test_database`

Create a test database with known joint structure.

- **Module**: `pat2vec.joint_distribution_generator.test_data.setup_fixture`
- **Signature**: `(db_path: Path | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `sftp_exists`

Checks if a file or directory exists on a remote SFTP server.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, config_obj: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `split_and_append_chunks`

Filters, splits, and re-appends clinical notes within a DataFrame.

- **Module**: `pat2vec.util.clinical_note_splitter`
- **Signature**: `(docs: pd.DataFrame, epr: bool=True, mct: bool=False, verbosity: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `split_and_save_csv`

Splits a DataFrame by a key and saves each subset as a CSV using multiprocessing.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(df: pd.DataFrame, client_idcode_column: str, save_folder: str, num_processes: int | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `split_clinical_notes`

Splits clinical notes from an EPR schema DataFrame into date-stamped chunks.

- **Module**: `pat2vec.util.clinical_note_splitter`
- **Signature**: `(clin_note: pd.DataFrame, verbosity_val: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `split_clinical_notes_mct`

Splits clinical notes from an MCT schema DataFrame into date-stamped chunks.

- **Module**: `pat2vec.util.clinical_note_splitter`
- **Signature**: `(clin_note: pd.DataFrame, verbosity_val: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `split_epic_clinical_notes`

Splits clinical notes from Epic schema DataFrame into date-stamped chunks.

- **Module**: `pat2vec.util.clinical_note_splitter`
- **Signature**: `(clin_note: pd.DataFrame, verbosity_val: int=0)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `status`

Display current system status including database schema version.

- **Module**: `pat2vec.cli`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `stringlist2pylist`

Converts a newline-separated string into a Python list and assigns it to a global variable.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(string_list: str, var_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `stringlist2searchlist`

Converts a newline-separated string into an Elasticsearch OR-separated search string.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(string_list: str, output_name: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `suggest_query_from_examples`

Generate a query definition from example documents.

- **Module**: `pat2vec.pat2vec_semantic.doctype.queries`
- **Signature**: `(example_texts: list[str] | None=None, example_ids: list[str] | None=None, method: str='keyword')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `suppress_gc_collect`

Neutralizes gc.collect() calls for the duration of the block.

- **Module**: `pat2vec.util.anonymisation_deid_documents`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `suppress_medcat_progress`

Silences MedCAT's own internal tqdm progress bar.

- **Module**: `pat2vec.util.anonymisation_deid_documents`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `temporary_file`

Context manager for creating and cleaning up temporary files.

- **Module**: `pat2vec.util.methods_annotation_multi_annots_to_df`
- **Signature**: `(suffix: str='.csv', delete: bool=True)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `test_clinicalbert`

Quick test of ClinicalBERT encoding functionality.

- **Module**: `pat2vec.pat2vec_semantic.util.clinicalbert_integration`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `test_datetime_formats`

Test the function with various datetime formats

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `()`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `time_batch`

Decorator to measure and log batch operation performance.

- **Module**: `pat2vec.performance.profiler`
- **Signature**: `(context: str='')`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `time_function`

Simple decorator to measure and log function execution time.

- **Module**: `pat2vec.performance.profiler`
- **Signature**: `(func: Callable)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `top1_classification`

Assign single best document type per document.

- **Module**: `pat2vec.pat2vec_semantic.doctype.pipeline`
- **Signature**: `(scored_df: pd.DataFrame, query_names: list[str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `tqdm_verbose`

Context manager that yields tqdm or plain iterator based on verbosity.

- **Module**: `pat2vec.pat2vec_semantic.doctype.preprocessing`
- **Signature**: `(iterable, desc: str, enabled: bool=True, verbosity: int=1)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `train_embedding_model`

Convenience function for training embedding models.

- **Module**: `pat2vec.pat2vec_semantic.document_retrieval.training_pipeline`
- **Signature**: `(documents_df: pd.DataFrame, model_loader: ModelLoader | None=None, text_column: str='body_analysed', label_column: str | None=None, desc_column: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `trim_text_to_token_limit`

Trim text to fit within token limit.

- **Module**: `pat2vec.pat2vec_semantic.modernbert_zeroshot.preprocessing.text_cleaner`
- **Signature**: `(text: str, tokenizer: Any, max_tokens: int)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `truncate_text`

Truncate text to maximum length.

- **Module**: `pat2vec.pat2vec_semantic.document_labeller.preprocessing`
- **Signature**: `(text: str, max_length: int=8000)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `try_parse_list_string`

Handles stringified list types like \"['procedure']\" or actual Python lists.

- **Module**: `pat2vec.util.helper_functions`
- **Signature**: `(val: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `update_global_start_date`

Updates the global start date if the provided start_date is later.

- **Module**: `pat2vec.util.config_pat2vec`
- **Signature**: `(self: T_config, start_date: datetime)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `update_pbar`

Updates a tqdm progress bar with clear phase tracking and detailed status info.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(current_pat_client_id_code: str, start_time: datetime, phase: str | ProgressBarPhase, description: str | None=None, t: tqdm | None=None, config_obj: Any | None=None, skipped_counter: int | Any | None=None, n_docs_to_annotate: int | None=None, **kwargs: Any)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate`

Validate configuration without executing workflow.

- **Module**: `pat2vec.cli`
- **Signature**: `(config: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_and_fix_global_dates`

Ensures global start date is before the global end date.

- **Module**: `pat2vec.util.config_pat2vec`
- **Signature**: `(config: T_config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_config`

Validate and create a ConfigSchema from a dictionary.

- **Module**: `pat2vec.util.config_schema`
- **Signature**: `(config_dict: dict[str, Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_config_before_run`

Validate configuration before running the analysis.

- **Module**: `pat2vec.util.config_validator`
- **Signature**: `(config: dict[str, Any] | object)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_configs_against_cluster`

Validate current configurations against a provided index mapping.

- **Module**: `pat2vec.util.elasticsearch_index_config`
- **Signature**: `(index_map: dict[str, str])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_credentials`

Validate credential configuration before attempting Elasticsearch connection.

- **Module**: `pat2vec.util.credentials`
- **Signature**: `(username_arg: str | None=None, password_arg: str | None=None, hosts_arg: list | None=None, api_key_arg: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_input_dates`

Validates start and end date components, accepting ints or strings.

- **Module**: `pat2vec.util.parse_date`
- **Signature**: `(start_year: int | str, start_month: int | str, start_day: int | str, end_year: int | str, end_month: int | str, end_day: int | str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_joint_distribution`

Run comprehensive validation on synthetic data.

- **Module**: `pat2vec.joint_distribution_generator.validation.comprehensive`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], categorical_columns: list[str] | None=None, numeric_columns: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `validate_marginal_similarity`

Validate that synthetic data preserves marginal statistics.

- **Module**: `pat2vec.joint_distribution_generator.validation.marginal_comparison`
- **Signature**: `(original_df: pd.DataFrame, cohort: list[dict[str, Any]], categorical_columns: list[str] | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `verify_split_data_concatenated`

Verifies split data by concatenating and comparing with the original.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(original_df: pd.DataFrame, client_idcode_column: str, save_folder: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `verify_split_data_individual`

Verifies split data by checking each individual CSV file.

- **Module**: `pat2vec.patvec_get_batch_methods.get_merged_batches`
- **Signature**: `(original_df: pd.DataFrame, client_idcode_column: str, save_folder: str)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `without_keys`

Returns a new dictionary excluding the specified keys.

- **Module**: `pat2vec.pat2vec_search.search_helper_functions`
- **Signature**: `(d: dict[Any, Any], keys: Iterable[Any])`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `write_csv_wrapper`

Writes CSV data to a file either locally or remotely.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path: str, csv_file_data: pd.DataFrame | None=None, config_obj: Any=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `write_remote`

Writes a pandas DataFrame to a remote file via SFTP.

- **Module**: `pat2vec.util.methods_get`
- **Signature**: `(path, csv_file, config_obj=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

## VISUALIZE Methods

### `plot_calibration_curve`

Plots the calibration curve (reliability diagram).

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(y_true, y_prob, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_cluster_distribution`

Plot distribution of documents across clusters.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_cluster_distribution`

Plot distribution of documents across clusters.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_cluster_vs_document_type`

Plot cluster distribution broken down by document type/description.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_cluster_vs_document_type`

Plot cluster distribution broken down by document type/description.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, method: str='kmeans', title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_confusion_matrix`

Plots a confusion matrix heatmap.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(y_true, y_pred, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_feature_importance`

Plots feature importances as a horizontal bar chart.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(importances, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_method_comparison`

Compare clustering results across different methods.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, cluster_cols: list[str] | None=None, title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_method_comparison`

Compare clustering results across different methods.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, cluster_cols: list[str] | None=None, title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_missing_data_patterns`

Plots a heatmap of missing data patterns.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(df, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_missing_pattern_bloods`

Plots missing client_idcodes for the top 50 most frequent items.

- **Module**: `pat2vec.util.post_processing_plotting`
- **Signature**: `(dfb: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_ner_results`

Generates plots to visualize NER (Named Entity Recognition) evaluation results.

- **Module**: `pat2vec.util.medcat_misc_methods`
- **Signature**: `(results_df: pd.DataFrame)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_precision_recall_curve`

Plots the Precision-Recall curve.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(y_true, y_score, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_query_similarity_distribution`

Plot query similarity distribution as heatmap.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, n_queries: int=3, title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_query_similarity_distribution`

Plot query similarity distribution as heatmap.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, n_queries: int=3, title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_roc_curve`

Plots the Receiver Operating Characteristic (ROC) curve.

- **Module**: `pat2vec.util.evaluation_methods_ploting`
- **Signature**: `(y_true, y_score, model_name, config)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_semantic_query_breakdown`

Plot how documents are distributed across semantic query matches.

- **Module**: `pat2vec.pat2vec_clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`

### `plot_semantic_query_breakdown`

Plot how documents are distributed across semantic query matches.

- **Module**: `pat2vec.pat2vec_semantic.clustering.cluster_by_queries`
- **Signature**: `(df: pd.DataFrame, queries: list[str], title: str | None=None)`
- **Elasticsearch Index**: `N/A`
- **Time Field**: `None`
