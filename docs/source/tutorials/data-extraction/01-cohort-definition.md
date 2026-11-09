# Tutorial 1: Defining Your Patient Cohort

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Understand what constitutes a valid patient cohort in pat2vec
2. Create CSV files with patient identifiers for processing
3. Query Elasticsearch directly for cohort definition using search patterns
4. Apply inclusion/exclusion criteria to refine your cohort

**Prerequisites:**
-(pat2vec installed and verified)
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
cohort_df = pd.DataFrame({
    "client_idcode": [
        "PAT001",
        "PAT002",
        "PAT003",
        "PAT004",
        "PAT005"
    ]
})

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

This method searches across document indices to find patients with matching terms.

#### Example: Find all patients with "diabetes" in their records

```python
from pat2vec import cohort_searcher_with_terms_and_search, config_class
import pandas as pd

# Configure connection (adjust these for your setup)
config = config_class(
    proj_name="diabetes_cohort",
    testing=True,  # Set to False when using real Elasticsearch
)

# Define search terms
search_terms = {
    "diabetes": ["diabetes", "dm2", "type 2 diabetes"],
    "hyperglycemia": ["hyperglycemia", "high blood sugar"]
}

# Perform the search
results_df = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    patient_ids=None,  # None = search all patients
    config=config,
    term_list=["diabetes"],
)

print(f"Found {len(results_df)} records containing 'diabetes'")
```

### Extracting Unique Patient IDs from Search Results

```python
# Get unique patient identifiers from search results
patient_ids = results_df['client_idcode'].unique().tolist()

# Save as cohort CSV
cohort_from_search = pd.DataFrame({
    "client_idcode": patient_ids
})

cohort_from_search.to_csv("diabetes_patients.csv", index=False)

print(f"Cohort saved with {len(cohort_from_search)} patients")
```

---

## Part 3: Advanced Cohort Definition Patterns

### Pattern 1: Cohort by Diagnosis Codes

Finding patients with specific ICD-10 or SNOMED CT codes:

```python
# Search for patients with specific diagnostic codes
diagnosis_codes = {
    "Type 2 Diabetes": ["E11", " diabetes type 2"],
    "Hypertension": ["I10", "high blood pressure"],
}

# You can search across multiple indices
results_diabetes = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    term_list=diagnosis_codes["Type 2 Diabetes"],
    config=config,
)

# Extract patient IDs
diabetes_patients = results_diabetes['client_idcode'].unique()
```

### Pattern 2: Cohort by Time Period

Finding patients with records within specific date ranges:

```python
from datetime import datetime

# Search for records between Jan 2020 and Dec 2023
results_time_filtered = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    term_list=["diabetes"],
    start_year=2020,
    start_month=1,
    end_year=2023,
    end_month=12,
    config=config,
)

print(f"Records from 2020-2023: {len(results_time_filtered)}")
```

### Pattern 3: Complex Cohort with Multiple Criteria

Find diabetic patients who also have cardiovascular records:

```python
# Get diabetes patients first
diabetes_results = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    term_list=["diabetes", "dm2"],
    config=config,
)
diabetes_patients = set(diabetes_results['client_idcode'].unique())

# Get cardiovascular patients
cv_results = cohort_searcher_with_terms_and_search(
    index_name="epr_documents",
    term_list=["cardiovascular", "heart disease", "chf"],
    config=config,
)
cv_patients = set(cv_results['client_idcode'].unique())

# Find intersection (patients with BOTH conditions)
diabetes_cv_cohort = list(diabetes_patients & cv_patients)

# Save to CSV
complex_cohort = pd.DataFrame({
    "client_idcode": diabetes_cv_cohort,
    "condition_combo": ["Diabetes + CVD"] * len(diabetes_cv_cohort)
})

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
    ~base_cohort['client_idcode'].isin(
        demographics[demographics['age'] < 18]['client_idcode']
    )
]

# Example 2: Exclude patients with incomplete records
complete_records = pd.read_csv("records_coverage.csv")

valid_patients = base_cohort[
    base_cohort['client_idcode'].isin(
        complete_records[complete_records['coverage_pct'] > 90]['client_idcode']
    )
]

# Save refined cohort
valid_patients[['client_idcode']].to_csv("refined_cohort.csv", index=False)
```

### Using pat2vec's Built-in Cohort Searcher

```python
from pat2vec import cohort_searcher_no_terms

# Get all patients with records in a specific time period
all_patients_2023 = cohort_searcher_no_terms(
    index_name="epr_documents",
    patient_ids=None,
    start_year=2023,
    end_year=2023,
    config=config,
)

unique_patients = all_patients_2023['client_idcode'].unique()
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
    if 'client_idcode' not in df.columns:
        raise ValueError("❌ Missing required column: client_idcode")

    # Check for duplicates
    duplicates = df['client_idcode'].duplicated().sum()
    print(f"Duplicate entries: {duplicates}")

    if duplicates > 0:
        print(f"⚠️  Removing {duplicates} duplicate entries")
        df = df.drop_duplicates(subset=['client_idcode'])

    # Check for empty values
    missing_ids = df['client_idcode'].isna().sum()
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
cohort_with_metadata = pd.DataFrame({
    "client_idcode": ["PAT001", "PAT002", "PAT003"],
    "diagnosis_date": ["2020-03-15", "2020-06-20", "2021-01-10"],
    "cohort_label": ["case", "control", "case"],
})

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
df['client_idcode'] = df['client_idcode'].str.strip()

# Convert to uppercase if needed (common in EHR systems)
df['client_idcode'] = df['client_idcode'].str.upper()
```

### Error 2: No Records Found for Search

**Problem**: Your search returns zero patients.

**Solution**:
- Verify Elasticsearch connection (`testing=False`)
- Check index name is correct ("epr_documents", "pims_apps", etc.)
- Use broadersearch terms first, then narrow down

---

## Next Steps

After defining your cohort:

1. **Configure extraction parameters** - See Tutorial 2
2. **Extract clinical data** - Process patients in cohort
3. **Build feature matrix** - Aggregate into analytical dataset

### Related Tutorials:
- [Tutorial 2: Configuring pat2vec](../config-reference/) (Coming soon)
- [Tutorial 3: Extracting Clinical Data](../data-extraction/) (Coming soon)

---

## References

- [pat2vec README](../../../README.md)
- [Configuration Guide](../../Configuration-Guide.md)
- [Elasticsearch Index Configuration](../../ELASTICSEARCH_INDEX_CONFIG_README.md)
