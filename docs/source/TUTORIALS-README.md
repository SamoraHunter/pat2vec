# pat2vec Tutorial Series

Welcome to the pat2vec tutorial series! These tutorials will teach you how to use pat2vec for clinical data extraction and feature engineering.

## Getting Started

### Prerequisites
- Python 3.10+ installed
- Elasticsearch accessible (or Docker for local testing)
- Basic understanding of pandas and SQL-like queries

### Installation
```bash
cd /workspaces/pat2vec
source pat2vec_env/bin/activate  # or pat2vec_env\Scripts\activate on Windows
```

## Tutorial Series

### **Tutorial 1: Cohort Definition**
`docs/source/tutorials/data-extraction/01-cohort-definition.md`

Learn how to:
- Create patient cohort CSV files
- Query Elasticsearch for patient cohorts
- Apply inclusion/exclusion criteria
- Validate your cohort before extraction

**Time**: ~45 minutes

---

### **Tutorial 2: Feature Engineering**
`docs/source/tutorials/data-extraction/02-feature-engineering.md`

Learn how to:
- Extract demographic features (age, gender, ethnicity)
- Process laboratory results and calculate statistics
- Work with medication records
- Filter MedCAT annotations by confidence and semantic types

**Time**: ~60 minutes

---

### **Tutorial 3: Batch Processing**
`docs/source/tutorials/data-extraction/03-batch-processing.md`

Learn how to:
- Understand batch vs merged batch processing
- Optimize memory usage for large cohorts
- Handle interrupted runs with recovery
- Scale processing across multiple patients

**Time**: ~45 minutes

---

### **Tutorial 4: Longitudinal Data Construction**
`docs/source/tutorials/data-extraction/04-longitudinal.md`

Learn how to:
- Configure global vs individual patient windows (IPW)
- Extract longitudinal feature vectors
- Calculate rolling statistics and temporal trends
- Build cohort-level time series analysis

**Time**: ~60 minutes

---

### **Tutorial 5: ML Dataset Preparation**
`docs/source/tutorials/data-science/01-ml-dataset-preparation.md`

Learn how to:
- Load pat2vec output for machine learning
- Handle missing values with appropriate imputation
- Split train/test correctly (patient-level, not record-level)
- Prepare data for binary classification

**Time**: ~90 minutes

---

### **Data Quality & Validation Guide**
`docs/source/tutorials/data-quality/01-validation-guide.md`

Learn how to:
- Assess data completeness and quality
- Validate clinical validity (age ranges, BMI, lab values)
- Perform temporal consistency checks
- Calculate automated data quality scores

**Time**: ~45 minutes

---

### **TROUBLESHOOTING Guide**
`docs/source/tutorials/TROUBLESHOOTING.md`

Common issues and quick fixes for:

| Problem | Quick Fix |
|---------|-----------|
| Connection timeout | Check credentials.py, increase timeout |
| No annotations found | Verify MedCAT loaded, lower acc threshold |
| Slow processing | Enable batch_mode=True, use database backend |
| OOM errors | Set prefetch_pat_batches=False |

---

### **Advanced: Customizing Feature Engineering**
`docs/source/tutorials/advanced/customizing-feature-engineering.md`

Learn how to:
- Adjust annotation filters and confidence thresholds
- Customize feature calculators with additional statistics
- Modify search behavior for specific use cases
- Debug feature extraction issues with logging
- Create custom feature aggregations

**Time**: ~90 minutes

---

### **Advanced: Adding New Get Methods**
`docs/source/tutorials/advanced/adding-new-get-methods.md`

Learn how to:
- Plan and design new clinical data type integrations
- Implement search, calculate, and get functions
- Configure Elasticsearch field mappings
- Integrate with batch processing pipeline
- Write tests and document your additions

**Time**: ~120 minutes

---

### **Advanced: Configuration FAQ & Argument Guide**
`docs/source/tutorials/config-faq.md`

Learn how to:
- Understand how each configuration argument changes functionality
- Choose the right feature extraction strategy for your research question
- Troubleshoot common configuration issues and conflicts
- Use advanced patterns (IPW, case-control studies, large cohorts)
- Optimize memory usage and processing speed

**Time**: ~60 minutes

---

## Finding More Help

- **Architecture Overview**: `docs/source/Architecture-and-Pipeline.md`
  Understand how pat2vec processes data end-to-end

- **Configuration Reference**: `docs/source/tutorials/config-reference.md`
  Learn about all configuration options

- **Config FAQ & Argument Guide**: `docs/source/tutorials/config-faq.md`
  Deep dive into argument interactions, patterns, and troubleshooting

---

## Learning Path Recommendations

**For Data Engineers new to healthcare data:**
1. Tutorial 1 (Cohort Definition)
2. Tutorial 2 (Feature Engineering)
3. Troubleshooting Guide

**For Data Scientists building ML models:**
1. Tutorial 1 (Cohort Definition)
2. Tutorial 5 (ML Dataset Preparation)
3. Tutorials 2-4 as needed for data understanding

**For researchers needing longitudinal analysis:**
1. Tutorial 4 (Longitudinal Construction)
2. Data Quality Guide
3. Revisit Tutorials 2-3 for extraction methods

---

## Advanced Topics

**For developers extending pat2vec:**
1. Customizing Feature Engineering Guide
2. Adding New Get Methods Guide
3. Architecture Overview for understanding system internals

---

## Additional Resources

- [pat2vec README](https://github.com/SamoraHunter/pat2vec/blob/main/README.md) - Project overview
- [Installation Guide](Installation.md) - Setup instructions
- [Configuration Guide](Configuration-Guide.md) - All config options
- [API Reference](api.rst) - Function documentation
