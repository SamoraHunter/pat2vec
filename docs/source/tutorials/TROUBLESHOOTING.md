# Troubleshooting Guide

## Common Issues and Solutions

---

## Connection Errors

### Issue: Elasticsearch Connection Times Out

**Symptoms**:
- Connection timeout errors in logs
- `Elasticsearch timeout` messages
- Empty results despite expecting data

**Solutions**:

1. **Check Elasticsearch is Running**
```bash
curl -X GET "http://localhost:9200/_cluster/health?pretty"
```

2. **Verify Credentials**
```python
from pat2vec.util.credentials import validate_credentials

# Returns (ok, errors); validates the hosts list in credentials.py plus
# username/password or API key settings.
ok, errors = validate_credentials()
if not ok:
    print("Check:")
    for message in errors:
        print(f"- {message}")
    print("- Network/firewall allows connection")
```

3. **Increase Timeout**
```python
# In config or initialization
config = config_class(
    # ... other options ...
    # Use custom client with increased timeout
)
cs = initialize_cogstack_client(config)
es = cs.elastic
es.transport.connection_pool.connectionPool.connectionClass.timeout = 60
```

---

## Annotation/ MedCAT Errors

### Issue: No Annotations Found

**Symptoms**:
- Empty annotation dataframes
- "No concepts found" messages

**Solutions**:

1. **Verify MedCAT Model is Loaded**
```python
from pat2vec import get_cat

cat = get_cat(config)
if cat is None or not hasattr(cat, "model"):
    print("MedCAT model not loaded properly")
```

2. **Check Text Extraction**
```python
# Ensure clinical text was extracted before annotation
docs_df = pd.read_csv(f"{proj_name}/current_pat_docs/PAT001/epr_docs.csv")
print(f"Documents with text: {docs_df['text'].notna().sum()}")
```

3. **Lower Confidence Threshold**
```python
config = config_class(
    annot_filter_options={
        "acc": 0.5,
        # ... other options
    }
)
```

---

## Performance Issues

### Issue: Processing Very Slow

**Solutions**:

1. **Use Merged Batches**
```python
from pat2vec import get_merged_pat_batch_bloods

# Fetches blood test observations for the whole cohort in one search
# and returns a single merged DataFrame.
merged_bloods_df = get_merged_pat_batch_bloods(
    client_idcode_list=pat2vec_obj.all_patient_list,
    search_term="",
    config_obj=config,
    cohort_searcher_with_terms_and_search=(
        pat2vec_obj.cohort_searcher_with_terms_and_search
    ),
)
```

2. **Enable Database Backend**
```python
config = config_class(
    storage_backend="database", db_connection_string="sqlite:///output.db"
)
```

3. **Reduce Data Scope**
```python
config = config_class(
    sample_treatment_docs=100,
    main_options={
        "demo": True,
        "bloods": False,
    },
)
```

---

## Quick Reference: Common Fixes

| Symptom | Quick Fix |
|---------|-----------|
| No Elasticsearch connection | Verify credentials.py has correct values |
| Empty patient list | Check patient IDs exist in indices |
| Slow processing | Enable batch_mode=True, use db_connection_string |
| OOM errors | Set prefetch_pat_batches=False |

---
