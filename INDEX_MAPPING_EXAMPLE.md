# Elasticsearch Index Mapping Configuration

## Overview

pat2vec now provides centralized configuration for Elasticsearch index names through a YAML configuration file. This abstraction layer allows you to:

1. **Use aliases instead of physical index names** - Configure your get methods to use indices via their Elastic Aliases
2. **Handle index name changes centrally** - Update one config file instead of modifying multiple source files
3. **Support different environments** - Different YAML configs for dev/staging/production

## Quick Start

### 1. Create Index Mappings Configuration File

Copy the example configuration file and customize it:

```bash
# From project root directory:
cp index_mappings.yaml.example index_mappings.yaml
```

Edit `index_mappings.yaml` with your custom mappings:

```yaml
# pat2vec Elasticsearch Index Mappings Configuration
#
# Keys: Function names (get methods) like get_appointments, get_demo, etc.
# Values: Your Elastic index name or alias that those functions should query

get_current_pat_bloods: bloods_data              # Index or alias for blood tests
get_appointments: appointments_alias             # Appointment scheduling data
get_demographics3: patient_metadata              # Patient demographics
get_demo: patient_metadata_demo                  # Demo alternative mapping
```

### 2. Use it in Your Code

The configuration is automatically loaded when you use pat2vec:

```python
from pat2vec.util.get_method_index_map import get_index_for_method, get_all_method_indices

# Get the configured index for a method
bloods_index = get_index_for_method("get_current_pat_bloods")
print(bloods_index)  # Shows: bloods_data (or your custom value)

# Get all configured mappings
all_mappings = get_all_method_indices()
for method, index in all_mappings.items():
    print(f"{method}: {index}")
```

## Configuration Methods

### Method 1: YAML Configuration File (Recommended)

**File:** `index_mappings.yaml` (in project root or config directory)

```yaml
# Example configuration with comments explaining each mapping
get_appointments: pims_apps_prod_alias          # PIMS appointments via alias
get_current_pat_bloods: bloods_index_prod       # Lab results via custom index name
get_demo: demographics_v2                         # Demographics by index name
get_demographics3: patient_metadata             # Patient metadata index
```

### Method 2: Environment Variable (Alternative)

Set `PAT2VEC_ELASTIC_INDEX_MAP` with JSON format:

```bash
export PAT2VEC_ELASTIC_INDEX_MAP='{"get_appointments":"pims_apps_prod","get_demo":"demo_v2"}'
```

The legacy name `PAT2VECELERLASTICINDEXMAP` is still accepted; if both are
set, `PAT2VEC_ELASTIC_INDEX_MAP` wins.

### Priority

Configuration sources are **layered** — each is applied on top of the previous,
so a source only needs to list the keys it wants to change:

1. Built-in `DEFAULT_INDEX_MAP` in
   `pat2vec/util/elasticsearch_index_mapping.py`
2. YAML file, searched in this order:
   - explicit `yaml_path` argument (programmatic use)
   - `PAT2VEC_INDEX_MAPPINGS_FILE` environment variable
   - `./index_mappings.yaml` (current working directory)
   - `~/index_mappings.yaml` (home directory)
3. `PAT2VEC_ELASTIC_INDEX_MAP` environment variable (JSON dict) — highest
   precedence, per key

Per key: environment variable > YAML > built-in defaults. Keys not mentioned
by a higher-priority source keep the value from the lower layers.

Note: `./index_mappings.yaml` is resolved relative to the current working
directory. Spawned worker processes (e.g. multiprocessing) may have a
different cwd — set `PAT2VEC_INDEX_MAPPINGS_FILE` to an absolute path so
every process reads the same file.

Quote YAML values that YAML would otherwise interpret as non-strings
(e.g. `no`, `on`, `null` become booleans/None).

The resolved configuration is cached in a lazy shared singleton. After
changing configuration at runtime (e.g. in tests), call
`refresh_index_mapping()` to force a re-read.

## Available Function Names and Default Indices

| Function Name | Default Index | Description |
|---------------|---------------|-------------|
| `get_appointments` | pims_apps* | PIMS appointments/scheduling data |
| `get_appointments_features` | pims_apps* | Features derived from appointment data |
| `get_ascribe_translog` | ascribe_translog | Ascribe translog data |
| `get_bed` | observations | Bed occupancy and location |
| `get_bed_features` | observations | Features derived from bed/observation data |
| `get_bmi_features` | observations | Body Mass Index measurements |
| `get_core_02` | observations | Core 02 (oxygen saturation) |
| `get_core_resus` | observations | Core resuscitation obs |
| `get_covid` | basic_observations | COVID-19 tracking data |
| `get_current_pat_annotations` | epr_documents | MedCAT annotations on EPR docs |
| `get_current_pat_annotations_features` | epr_documents (alias of `get_current_pat_annotations`) | Features from MedCAT annotations |
| `get_current_pat_annotations_mrc_cs` | observations | MRC CS annotations |
| `get_current_pat_bloods` | basic_observations | Laboratory blood test results |
| `get_current_pat_diagnostics` | order | Diagnostic orders/results |
| `get_current_pat_drugs` | order | Medication drug orders |
| `get_current_pat_epic_clinical_notes_annotations` | epic_clinical_notes | Epic clinical notes annotations |
| `get_current_pat_epic_clinical_notes_appointments_annotations` | epic_clinical_notes_appointments | Epic clinical notes appointments annotations |
| `get_current_pat_epic_imaging_reports_annotations` | epic_imaging_reports | Epic imaging reports annotations |
| `get_current_pat_epic_medical_history_annotations` | epic_medical_history | Epic medical history annotations |
| `get_current_pat_epic_orders_annotations` | epic_orders | Epic orders annotations |
| `get_current_pat_height` | observations | Patient height measurements |
| `get_current_pat_obs` | observations | General observation data |
| `get_current_pat_problem_list` | observations | Problem list entries |
| `get_current_pat_report_annotations` | basic_observations | MedCAT annotations on reports |
| `get_current_pat_smoking` | observations (alias of `get_smoking`) | Smoking status obs |
| `get_current_pat_textual_obs_annotations` | basic_observations | Textual observation annotations |
| `get_current_pat_weight` | observations | Patient weight measurements |
| `get_demo` | epr_documents | Patient demographics (alias of demographics3) |
| `get_demographics3` | epr_documents | Patient demographics from EPR |
| `get_demographics_data` | epr_documents (alias of `get_demo`) | Demographics batch data |
| `get_deprivation_features` | "" (alias of `get_deprivation_index`) | Deprivation index features |
| `get_deprivation_index` | "" (no index) | Deprivation index calculation |
| `get_drug_features` | order (alias of `get_current_pat_drugs`) | Drug feature calculations |
| `get_epic_clinical_notes` | epic_clinical_notes | Epic clinical notes |
| `get_epic_clinical_notes_appointments` | epic_clinical_notes_appointments | Notesappointment metadata |
| `get_epic_encounters` | epic_encounters | Epic hospital admissions |
| `get_epic_imaging_reports` | epic_imaging_reports | Imaging reports |
| `get_epic_lab_results` | epic_lab_results | Lab test results |
| `get_epic_medical_history` | epic_medical_history | Medical history |
| `get_epic_orders` | epic_orders | Epic electronic orders |
| `get_epic_patients` | epic_patients | Patient master directory |
| `get_height_features` | observations (alias of `get_current_pat_height`) | Height feature calculations |
| `get_hosp_site` | observations | Hospital site/location |
| `get_news` | observations | National Early Warning Score |
| `get_news_features` | observations | News score features |
| `get_obs_features` | observations | General observation features |
| `get_smoking` | observations | Smoking status obs |
| `get_vte_status` | observations | VTE risk assessment |
| `get_vte_status_features` | observations | VTE status features |
| `get_weight_features` | observations | Patient weight features |

### Alias and deprecated keys

Overrides set under an **alias key** are forwarded to the canonical key at
load time, so overriding either name propagates to all dependent functions
(e.g. `get_bed_features` → `get_bed`, `get_demographics_data` → `get_demo`,
`get_current_pat_smoking` → `get_smoking`, `get_height_features` →
`get_current_pat_height`, `get_drug_features` → `get_current_pat_drugs`).

Overrides set under a **deprecated key** (`get_epic_clinical_notes_annotations`,
`get_epic_clinical_notes_appointments_annotations`,
`get_epic_imaging_reports_annotations`, `get_epic_medical_history_annotations`)
are forwarded to the corresponding `get_current_pat_epic_*_annotations` key,
with a deprecation warning. Unknown keys produce a warning (with a
did-you-mean suggestion) and have no effect.

## YAML Example with Comments

```yaml
# ==========================================
# pat2vec Index Mappings Configuration
# ==========================================
#
# This file allows you to override default Elasticsearch index names.
#
# To use: Copy this file to 'index_mappings.yaml' and edit it.
# The file is gitignored by default so your custom mappings won't be committed.
#
# Format:
#   function_name: index_or_alias
#
# You can use either:
#   - Physical index name (e.g., basic_observations)
#   - Elastic alias pointing to an index (e.g., bloods_data_prod)

# --- Blood Test Methods ---
get_current_pat_bloods: bloods_index_production

# --- Appointment Methods ---
# PIMS appointments data - using Elastic alias
get_appointments: appointments_prod_alias

# --- Demographic Methods ---
get_demographics3: patient_metadata_v2
get_demo: demographics_default              # If you want get_demo to use a different index

# --- Order/Drug/Diagnostic Methods ---
get_current_pat_diagnostics: orders_data_prod
get_current_pat_drugs: medication_orders    # Using alias for drug orders

# --- Observation Methods ---
get_bed: bed_observations
get_bmi_features: obs_bmi_index
get_core_02: core_oxygen_obs
get_core_resus: resusitation_obs
get_hosp_site: hospital_site_obs
get_news: news_score_obs
get_smoking: smoking_status_obs
get_vte_status: vte_assessment_obs

# --- EPR Document Methods ---
get_current_pat_annotations: epr_docs_annotated
get_epic_encounters: epic_admissions_index
get_epic_imaging_reports: imaging_results_prod
get_epic_patients: patient_directory_main
get_epic_lab_results: lab_orders_electronic
get_epic_orders: epic_orders_xml
get_epic_medical_history: medical_summary_v2
get_epic_clinical_notes: clinical_text_note
get_epic_clinical_notes_appointments: notes_meta_appointment

# --- Additional Methods ---
get_current_pat_report_annotations: reports_annotations
get_covid: covid_tracking_data
```

## Programmatic API

For advanced use cases:

```python
from pat2vec.util.elasticsearch_index_mapping import (
    IndexMapping,
    get_canonical_index_name,
    get_default_index_mapping,
    load_index_mapping_from_yaml,
    refresh_index_mapping,
    resolve_index_name,
    save_index_mapping_to_config,
)

# Load from specific YAML file
mapping = load_index_mapping_from_yaml("config/my_custom_mappings.yaml")

# Update a single mapping programmatically
mapping.update_index("get_appointments", "new_appointments_alias")

# Save current configuration to YAML
save_index_mapping_to_config(mapping, "saved_mappings.yaml")

# Resolve the effective index name for a get method (respects overrides)
index = resolve_index_name("get_current_pat_bloods")  # -> "basic_observations"

# Map a (possibly overridden) index name back to its canonical default
canonical = get_canonical_index_name("bloods_data")  # -> "basic_observations"

# Force a re-read of the configuration after runtime changes
refresh_index_mapping()

# Save only the explicitly overridden keys (diff-style config file)
save_index_mapping_to_config(mapping, "saved_mappings.yaml", overrides_only=True)
```

## Migration Guide

### Before: Hardcoded Indices in Multiple Files

```python
# In get_method_bloods.py:
index_name="basic_observations"

# In get_method_demo.py:
index_name="epr_documents"

# If index names change, you must update multiple files!
```

### After: Single YAML Configuration File

1. Create `index_mappings.yaml` in project root:

```yaml
get_current_pat_bloods: bloods_new_index_name  # Changed from basic_observations
get_demo: demographics_prod_alias              # Using alias instead of epr_documents
```

2. No code changes needed! pat2vec automatically reads the YAML and uses your custom indices.

## Benefits

1. **No Code Changes Required** - Existing pat2vec functions work without modification
2. **Environment Flexibility** - Different config files per environment (dev, staging, prod)
3. **Alias Support** - Use Elastic aliases for better index management
4. **Centralized Management** - Single source of truth in one YAML file
5. **Version Control Friendly** - Example file included, actual config gitignored

## Troubleshooting

### Error: "Configuration file not found"

Make sure you have created `index_mappings.yaml`:

```bash
ls -la index_mappings.yaml
```

If missing:
```bash
cp index_mappings.yaml.example index_mappings.yaml
```

### Warning: "Index name 'xxx' contains characters that are invalid ..."

This is just a warning. Check your Elastic cluster's actual index
names/aliases. Wildcards (`*`) and comma-separated multi-index targets are
allowed; uppercase letters, whitespace and `\/"<>|;#?` are not valid in
Elasticsearch index names.

### Warning: "Index mapping key 'xxx' is not a known pat2vec get method key"

The key in your YAML/env config is misspelled or does not exist, so it has
no effect. The warning includes a did-you-mean suggestion; see the table
above for valid function names.

### Error: "Malformed YAML in index mappings configuration"

The YAML file could not be parsed. pat2vec logs the parse error and ignores
that file, falling back to lower-priority configuration (other sources or
built-in defaults). Quote values that YAML interprets specially
(`no`, `on`, `null`, ...).

### Method returns None

Verify the function name in your YAML matches exactly with pat2vec's get method names.
See the table above for correct function names.

### Overrides seem ignored in spawned worker processes

`./index_mappings.yaml` is resolved relative to the current working
directory, which can differ in multiprocessing workers. Set
`PAT2VEC_INDEX_MAPPINGS_FILE` to an absolute path so every process reads the
same file.
