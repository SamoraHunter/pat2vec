API Reference
=============

This section provides an auto-generated summary of the `pat2vec` public API.

Main Pipeline
-------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.main_pat2vec.main
   pat2vec.config_class

Search Methods
--------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.CogStack
   pat2vec.cohort_searcher_with_terms_and_search
   pat2vec.cohort_searcher_with_terms_no_search
   pat2vec.cohort_searcher_no_terms
   pat2vec.cohort_searcher_no_terms_fuzzy

Feature Extraction Methods (get_methods)
----------------------------------------

Patient Data Retrieval
~~~~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.get_appointments
   pat2vec.get_bed
   pat2vec.get_current_pat_bloods
   pat2vec.get_smoking
   pat2vec.get_demographics3
   pat2vec.get_demo
   pat2vec.get_covid
   pat2vec.get_core_02
   pat2vec.get_core_resus
   pat2vec.get_news
   pat2vec.get_vte_status
   pat2vec.calculate_bmi_features
   pat2vec.get_deprivation_index
   pat2vec.calculate_deprivation_features
   pat2vec.search_deprivation

Clinical Documents and Annotations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.get_epic_clinical_notes
   pat2vec.get_current_pat_annotations
   pat2vec.get_current_pat_annotations_mrc_cs
   pat2vec.multi_annots_to_df

Post-Processing Methods
-----------------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.merge_bloods_csv
   pat2vec.merge_drugs_csv
   pat2vec.merge_demographics_csv
   pat2vec.build_merged_bloods
   pat2vec.optimize_dtypes

Configuration and Utilities
----------------------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.config_class.__init__
   pat2vec.IndexConfig
   pat2vec.PathsClass

Batch Processing
----------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.prefetch_batches
   pat2vec.BatchConfig
   pat2vec.main_batch

Anonymization
-------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.DeIdAnonymizer
   pat2vec.ColumnAnonymizer
   pat2vec.anonymize_feature_names
   pat2vec.deanonymize_feature_names

Helper Functions
----------------

.. autosummary::
   :toctree: generated/
   :recursive:

   pat2vec.list_chunker
   pat2vec.dataframe_generator
   pat2vec.get_all_fields_for_method
   pat2vec.set_index_safe_wrapper
