# Tutorial 1: Defining Your Patient Cohort

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Understand what constitutes a valid patient cohort in pat2vec
2. Create CSV files with patient identifiers for processing
3. Query Elasticsearch directly for cohort definition using search patterns
4. Apply inclusion/exclusion criteria to refine your cohort

**Prerequisites:**
- pat2vec installed and verified
- Basic understanding of SQL-like queries
- Access to Elasticsearch cluster with EHR data

---

## Overview: Patient Cohorts in pat2vec

In pat2vec, a **cohort** is simply a CSV file containing one or more patient identifiers. The system extracts clinical data for each patient listed.

### Minimal Cohort Format

```csv
client_idcode
PAT001
PAT002
PAT003
```

That's it! pat2vec will process every patient in this list using the configuration you specify.

But real-world research often requires more complex cohort definitions...

---

## Part 1: Creating a Basic Patient List

### Step 1: Understanding the Required Format

Every cohort CSV must have:

| Column | Description | Example Values |
|--------|-------------|----------------|
| `client_idcode` | **Required** - Unique patient identifier in Elasticsearch | "PAT001", "NMH45678" |

### Creating Your First Cohort File

Let's create a simple patient cohort using Python:

```python
import pandas as pd

# Create a basic patient list
cohort_df = pd.DataFrame(
    {"client_idcode": ["PAT001", "PAT002", "PAT003", "PAT004", "PAT005"]}
)

# Save to CSV (required format for pat2vec)
cohort_df.to_csv("my_first_cohort.csv", index=False)

print("Cohort saved to: my_first_cohort.csv")
```

### Checking Your Cohort File

```python
# Verify the file was created correctly
cohorted_data = pd.read_csv("my_first_cohort.csv")

print(f"Total patients in cohort: {len(cohorted_data)}")
print("\nFirst 3 patients:")
print(cohorted_data.head(3))
```

**Expected Output:**
```csv
client_idcode
PAT001
PAT002
PAT003
```

---

## Part 2: Defining Cohorts Using Elasticsearch Queries

Most clinical research requires **selecting patients based on specific criteria**. pat2vec provides flexible querying methods.

### Method: `cohort_searcher_with_terms_and_search()`

This method searches across document indices. It combines an exact-match
terms filter (typically a list of candidate patient IDs) with a full-text
`query_string` for the clinical terms of interest.

#### Example: Find records mentioning "diabetes" for a candidate cohort

```python
import pandas as pd

from pat2vec import cohort_searcher_with_terms_and_search, config_class

# Configure connection (requires valid credentials.py for real data)
config = config_class(
    proj_name="diabetes_cohort",
    testing=False,  # Real Elasticsearch searches; use True for dummy data
)

# Start from a pool of candidate patients (e.g., an existing cohort file)
candidate_ids = pd.read_csv("candidate_patients.csv")["client_idcode"].tolist()

# Perform the search: exact-match filter on patient IDs, full-text
# query for the clinical terms.
results_df = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "document_description", "updatetime"],
    term_name="client_idcode.keyword",
    entered_list=candidate_ids,
    search_string="diabetes OR dm2 OR \"type 2 diabetes\"",
    config_obj=config,
)

print(f"Found {len(results_df)} records containing 'diabetes'")
```

### Extracting Unique Patient IDs from Search Results

```python
# Get unique patient identifiers from search results
patient_ids = results_df["client_idcode"].unique().tolist()

# Save as cohort CSV
cohort_from_search = pd.DataFrame({"client_idcode": patient_ids})

cohort_from_search.to_csv("diabetes_patients.csv", index=False)

print(f"Cohort saved with {len(cohort_from_search)} patients")
```

---

## Part 3: Advanced Cohort Definition Patterns

### Pattern 1: Cohort by Diagnosis Codes

Finding patients with specific ICD-10 or SNOMED CT codes:

```python
# Search for patients with specific diagnostic codes.
# Codes and synonyms go into the full-text query string.
results_diabetes = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "document_description"],
    term_name="client_idcode.keyword",
    entered_list=candidate_ids,
    search_string="E11 OR \"diabetes type 2\" OR \"type 2 diabetes\"",
    config_obj=config,
)

# Extract patient IDs
diabetes_patients = results_diabetes["client_idcode"].unique()
```

### Pattern 2: Cohort by Time Period

The cohort searchers have no date-range parameters. Constrain the time
period inside the query string using Elasticsearch range syntax on the
document time field (the exact field name depends on your cluster's index
mapping; `observationdocument_recordeddtm` is used by pat2vec's own batch
getters), or filter the results afterwards with pandas:

```python
# Search for diabetes records between Jan 2020 and Dec 2023
results_time_filtered = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "document_description", "observationdocument_recordeddtm"],
    term_name="client_idcode.keyword",
    entered_list=candidate_ids,
    search_string=(
        "(diabetes OR dm2) AND "
        "observationdocument_recordeddtm:[2020-01-01 TO 2023-12-31]"
    ),
    config_obj=config,
)

print(f"Records from 2020-2023: {len(results_time_filtered)}")
```

### Pattern 3: Complex Cohort with Multiple Criteria

Find diabetic patients who also have cardiovascular records:

```python
# Get diabetes patients first
diabetes_results = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "document_description"],
    term_name="client_idcode.keyword",
    entered_list=candidate_ids,
    search_string="diabetes OR dm2",
    config_obj=config,
)
diabetes_patients = set(diabetes_results["client_idcode"].unique())

# Get cardiovascular patients
cv_results = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    fields_list=["client_idcode", "document_description"],
    term_name="client_idcode.keyword",
    entered_list=candidate_ids,
    search_string="cardiovascular OR \"heart disease\" OR chf",
    config_obj=config,
)
cv_patients = set(cv_results["client_idcode"].unique())

# Find intersection (patients with BOTH conditions)
diabetes_cv_cohort = list(diabetes_patients & cv_patients)

# Save to CSV
complex_cohort = pd.DataFrame(
    {
        "client_idcode": diabetes_cv_cohort,
        "condition_combo": ["Diabetes + CVD"] * len(diabetes_cv_cohort),
    }
)

complex_cohort.to_csv("diabetes_and_cvd.csv", index=False)
```

---

## Part 4: Applying Inclusion/Exclusion criteria

Real-world research often requires excluding certain patients:

### Common Exclusion Criteria Patterns

```python
import pandas as pd

# Load your base cohort
base_cohort = pd.read_csv("diabetes_patients.csv")

# Example 1: Exclude patients under age 18
# (Assumes you have demographics data)
demographics = pd.read_csv("all_demographics.csv")
adults_only = base_cohort[
    ~base_cohort["client_idcode"].isin(
        demographics[demographics["age"] < 18]["client_idcode"]
    )
]

# Example 2: Exclude patients with incomplete records
complete_records = pd.read_csv("records_coverage.csv")

valid_patients = base_cohort[
    base_cohort["client_idcode"].isin(
        complete_records[complete_records["coverage_pct"] > 90]["client_idcode"]
    )
]

# Save refined cohort
valid_patients[["client_idcode"]].to_csv("refined_cohort.csv", index=False)
```

### Using pat2vec's Built-in Cohort Searcher

`cohort_searcher_no_terms` runs a pure query-string search (no terms filter):

```python
from pat2vec import cohort_searcher_no_terms

# Get all patients with records in a specific time period
all_patients_2023 = cohort_searcher_no_terms(
    index_name="epr_documents",
    fields_list=["client_idcode", "observationdocument_recordeddtm"],
    search_string="observationdocument_recordeddtm:[2023-01-01 TO 2023-12-31]",
    config_obj=config,
)

unique_patients = all_patients_2023["client_idcode"].unique()
print(f"Patients with records in 2023: {len(unique_patients)}")
```

---

## Part 5: Validation and QualityCheck

### Checking Cohort Integrity

```python
def validate_cohort(cohort_path):
    """Validate a cohort CSV file before processing"""
    df = pd.read_csv(cohort_path)

    print(f"Total patients: {len(df)}")

    # Check required column exists
    if "client_idcode" not in df.columns:
        raise ValueError("❌ Missing required column: client_idcode")

    # Check for duplicates
    duplicates = df["client_idcode"].duplicated().sum()
    print(f"Duplicate entries: {duplicates}")

    if duplicates > 0:
        print(f"⚠️  Removing {duplicates} duplicate entries")
        df = df.drop_duplicates(subset=["client_idcode"])

    # Check for empty values
    missing_ids = df["client_idcode"].isna().sum()
    print(f"Missing patient IDs: {missing_ids}")

    return df


# Validate your cohort
validated_cohort = validate_cohort("diabetes_patients.csv")
print("\n✅ Cohort validation passed!")
```

---

## Part 6: Saving and Sharing Your Cohort

### Best Practices for Cohort Files

1. **Always include `client_idcode` column** (required by pat2vec)
2. **Add metadata columns** (optional but helpful):
   - `cohort_name`: Study name
   - `diagnosis_date`: Anchor date for time windows
   - `inclusion_criteria`: Description of selection criteria

### Example: Cohort with Metadata

```python
cohort_with_metadata = pd.DataFrame(
    {
        "client_idcode": ["PAT001", "PAT002", "PAT003"],
        "diagnosis_date": ["2020-03-15", "2020-06-20", "2021-01-10"],
        "cohort_label": ["case", "control", "case"],
    }
)

cohort_with_metadata.to_csv("study_cohort_2024.csv", index=False)
```

---

## Common Errors and Solutions

### Error 1: Patient ID Not Found in Elasticsearch

**Problem**: pat2vec can't find your patient identifiers.

**Solution**: Verify the format matches Elasticsearch:
- Check case sensitivity (Elasticsearch is often case-sensitive)
- Remove leading/trailing whitespace
- Ensure IDs exist in the cluster

```python
# Clean patient IDs
df["client_idcode"] = df["client_idcode"].str.strip()

# Convert to uppercase if needed (common in EHR systems)
df["client_idcode"] = df["client_idcode"].str.upper()
```

### Error 2: No Records Found for Search

**Problem**: Your search returns zero patients.

**Solution**:
- Verify Elasticsearch connection (`testing=False`)
- Check index name is correct ("epr_documents", "pims_apps", etc.)
- Use broader search terms first, then narrow down

---

## Next Steps

After defining your cohort:

1. **Configure extraction parameters** - See Tutorial 2
2. **Extract clinical data** - Process patients in cohort
3. **Build feature matrix** - Aggregate into analytical dataset

### Related Tutorials:
- [Configuration Reference](../config-reference.md) - All configuration options
- [Tutorial 2: Feature Engineering](02-feature-engineering.md) - Extracting and engineering clinical features
- [Tutorial 3: Batch Processing](03-batch-processing.md) - Efficient large-cohort processing

---

## References

- [pat2vec README](https://github.com/SamoraHunter/pat2vec/blob/main/README.md)
- [Configuration Guide](../../Configuration-Guide.md)
- [Elasticsearch Index Configuration](../../ELASTICSEARCH_INDEX_CONFIG_README.md)
