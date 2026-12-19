# How to Filter Blood Results in pat2vec

## Quick Answer: Extract Potassium Results (Value >= 6.0)

```python
from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data

df_potassium = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=all_patient_list,
    additional_custom_search_string='AND basicobs_itemname_analysed:"Potassium" AND (+basicobs_value_numeric:[6.0 TO *])',
    output_filename="potassium_results.csv",
)
```

## Understanding the Search Pattern

Blood results in pat2vec are stored in the `basic_observations` Elasticsearch index with these key fields:

| Field | Description | Example Value |
|-------|-------------|---------------|
| `client_idcode` | Patient identifier | "PAT123" |
| `basicobs_itemname_analysed` | Test name (e.g., Potassium, Glucose) | "Potassium", "HbA1c" |
| `basicobs_value_numeric` | Numeric test result | 5.2, 6.1, 7.8 |
| `basicobs_entered` | Test date/time | "2024-03-15T10:30:00Z" |

## Elasticsearch Query Syntax for Filtering

### 1. Filter by Test Name Only
```python
# Find all potassium results
additional_custom_search_string = 'AND basicobs_itemname_analysed:"Potassium"'
```

### 2. Filter by Value Range (>= 6.0)
```python
# Find all results where value >= 6.0
additional_custom_search_string = "+basicobs_value_numeric:[6.0 TO *]"
```

### 3. Combined: Test Name + Value Condition
```python
# Potassium with value >= 6.0 (HYPERKALEMIA)
additional_custom_search_string = (
    'AND basicobs_itemname_analysed:"Potassium" (+basicobs_value_numeric:[6.0 TO *])'
)
```

### 4. Multiple Tests Filter
```python
# Either high potassium OR low potassium
additional_custom_search_string = 'AND (basicobs_itemname_analysed:"Potassium" AND ((+basicobs_value_numeric:[6.0 TO *]) OR (+basicobs_value_numeric:[* TO 3.5])))'
```

### 5. Case-Insensitive Search
```python
# Test if item name is stored in different cases
additional_custom_search_string = 'AND (basicobs_itemname_analysed:"potassium" OR basicobs_itemname_analysed:"Potassium") (+basicobs_value_numeric:[6.0 TO *])'
```

## Complete Working Example

### With an Existing Patient List

```python
import pandas as pd
from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class
from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data

# Initialize pat2vec
config_obj = config_class(
    testing=True,  # Set to False when using real data
    proj_name="potassium_filtering_example",
)

pat2vec_obj = main(config_obj=config_obj, cogstack=True)

# Get patient list (or use your own cohort)
df_cohort = pd.read_csv("treatment_docs.csv")
patient_list = df_cohort["client_idcode"].tolist()

# Extract potassium results with value >= 6.0
df_hyperkalemia = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=patient_list,
    additional_custom_search_string='AND basicobs_itemname_analysed:"Potassium" (+basicobs_value_numeric:[6.0 TO *])',
    output_filename="hyperkalemia_results.csv",
    overwrite=True,
)

# View results
print(f"Found {len(df_hyperkalemia)} potassium test records with value >= 6.0")
print(df_hyperkalemia.head())

# Save to CSV
df_hyperkalemia.to_csv("hyperkalemia_export.csv", index=False)
```

### Starting Without a Patient List File

`search_bloods_data` requires an explicit patient list (`client_id_codes` cannot be `None`). Even in testing mode, use the cohort that pat2vec assembles for you: after constructing the pipeline object, `pat2vec_obj.all_patient_list` holds the patient IDs (dummy patients when `testing=True`).

```python
from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class
from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data

# Initialize pat2vec with testing=True to generate dummy data
config_obj = config_class(
    testing=True,  # Uses dummy data generator
    proj_name="potassium_filtering_no_cohort",
)

pat2vec_obj = main(config_obj=config_obj, cogstack=True)

# Use the auto-assembled cohort (dummy patients in testing mode)
patient_list = pat2vec_obj.all_patient_list
print(f"Cohort size: {len(patient_list)} patients")

# Extract potassium results for the whole dummy cohort
df_hyperkalemia = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=patient_list,
    additional_custom_search_string='AND basicobs_itemname_analysed:"Potassium" (+basicobs_value_numeric:[6.0 TO *])',
    output_filename="hyperkalemia_all_patients.csv",
    overwrite=True,
)

# View results
print(f"Found {len(df_hyperkalemia)} potassium test records with value >= 6.0")
if not df_hyperkalemia.empty:
    print("\nPatient IDs with high potassium:")
    print(df_hyperkalemia["client_idcode"].unique())
    print("\nDetailed results:")
    print(
        df_hyperkalemia[
            [
                "client_idcode",
                "basicobs_itemname_analysed",
                "basicobs_value_numeric",
                "basicobs_entered",
            ]
        ].head(10)
    )
else:
    print("No potassium results with value >= 6.0 found in the dummy dataset.")
```

**Note:** In pat2vec's testing mode, only a small cohort is generated (the dummy Elasticsearch generator creates 10 patients by default). If you don't find any potassium tests in the dummy data, this is expected behavior - the dummy data generator creates basic test types. For real-world use, always provide your own patient list from an existing cohort.


**For Live Elasticsearch:** Replace `testing=True` with `testing=False` and add your credentials path.

### Advanced: Search All Patients From ES Directly

For a live Elasticsearch without any pre-existing patient list file, you need to extract patients first. This requires access to the documents index:

```python
import pandas as pd
from pat2vec.main_pat2vec import main
from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data
from pat2vec.pat2vec_pat_list.get_patient_treatment_list import get_all_patients_list
from pat2vec.util.config_pat2vec import config_class

# Get all patients from ES (requires treatment_docs or similar source)
config_obj = config_class(
    testing=False,
    credentials_path="../global_files/credentials.py",
)

pat2vec_obj = main(config_obj=config_obj, cogstack=True)

# Step 1: Extract patient IDs from documents index
patient_list = get_all_patients_list(
    config_obj
)  # Requires valid treatment_docs path in config

# Step 2: Search for potassium >= 6.0
df_potassium_high = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=patient_list,
    additional_custom_search_string='AND basicobs_itemname_analysed:"Potassium" (+basicobs_value_numeric:[6.0 TO *])',
)
```

## Advanced Filtering Examples

The `additional_custom_search_string` is appended to the standard bloods query, so
combine the `basicobs_*` fields shown above with boolean operators.

## Troubleshooting

### No Results Found?
1. Check field names match your data (case-sensitive)
2. Verify test name spelling: "Potassium" vs "potassium"
3. Ensure date range is correct
4. Try without value filter first: just test name

### Search Syntax Errors:
- Use parentheses to group conditions: `((condition1) OR (condition2))`
- Escape special characters if needed
- Test with a simple query first, then add filters

### Value Range Not Working:
- Ensure you're using the correct field: `basicobs_value_numeric` (not text fields)
- Check value format: use decimal point (6.0), not comma (6,0)

## See Also
- [Example Searches Notebook](../../../notebooks/example_searches_test.ipynb) - Complete examples of all search functions
- [Search Documentation](../Searches.md) - Elasticsearch query syntax guide
- [Feature Engineering Tutorial](../tutorials/advanced/customizing-feature-engineering.md) - Post-processing filtered data
## Find Patients With High Potassium (No Pre-Defined Patient List)

If you have access to a live Elasticsearch but don't have an existing patient list, you can search for blood results first. The `search_bloods_data` function requires patient IDs, so instead use the patient cohort extraction methods:

```python
import pandas as pd
from pat2vec.main_pat2vec import main
from pat2vec.util.config_pat2vec import config_class
from pat2vec.pat2vec_get_methods.get_method_bloods import search_bloods_data

# Initialize pat2vec with REAL Elasticsearch (NOT testing mode)
config_obj = config_class(
    testing=False,  # Use real Elasticsearch connection
    proj_name="potassium_live_query",
)

pat2vec_obj = main(config_obj=config_obj, cogstack=True)

# Step 1: Get list of ALL patients from blood observations index
# pat2vec stores patient IDs in the epr_documents index by default
from pat2vec.pat2vec_pat_list.get_patient_treatment_list import get_all_patients_list

all_patients = get_all_patients_list(config_obj)
print(f"Total patients found in Elasticsearch: {len(all_patients)}")

# Step 2: Search for high potassium results for all patients
df_potassium_high = search_bloods_data(
    cohort_searcher_with_terms_and_search=pat2vec_obj.cohort_searcher_with_terms_and_search,
    client_id_codes=all_patients,  # Use the extracted patient list
    additional_custom_search_string='AND basicobs_itemname_analysed:"Potassium" (+basicobs_value_numeric:[6.0 TO *])',
    output_filename="potassium_high_results.csv",
)

print(f"Found {len(df_potassium_high)} high potassium records")
print(
    f"Unique patients with potassium >= 6.0: {df_potassium_high['client_idcode'].nunique()}"
)

# View the results
if not df_potassium_high.empty:
    print("\nSample of high potassium results:")
    print(
        df_potassium_high[
            [
                "client_idcode",
                "basicobs_itemname_analysed",
                "basicobs_value_numeric",
                "basicobs_entered",
            ]
        ].head()
    )
```

**Alternative: Direct Elasticsearch Search (Advanced)**

If you have no patient cohort at all, `cohort_searcher_with_terms_and_search` cannot help (it requires an `entered_list` of patient IDs). Use `cohort_searcher_no_terms` instead, which runs a plain boolean query against the index with no patient filter:

```python
from pat2vec.pat2vec_search.cogstack_search_methods import (
    cohort_searcher_no_terms,
)

# Search basic_observations index directly for high potassium records
high_potassium_records = cohort_searcher_no_terms(
    index_name="basic_observations",
    fields_list=[
        "client_idcode",
        "basicobs_itemname_analysed",
        "basicobs_value_numeric",
    ],
    search_string='basicobs_itemname_analysed:"Potassium" AND basicobs_value_numeric:[6.0 TO *]',
)
```

Note this returns at most 10,000 hits (the searcher's page size).

**When to use this approach:**
- You don't have a pre-defined cohort of patients
- You want to find patients based on their lab results first
- Your Elasticsearch has blood observations indexed and you can search directly
