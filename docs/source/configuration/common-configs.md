# Common Configuration Patterns

Pre-built configuration patterns for common research scenarios.

## Contents

- [Diabetes Research](#diabetes-research)
- [Cardiology Studies](#cardiology-studies)
- [Pediatric Cohorts](#pediatric-cohorts)
- [Large-Scale Population Studies](#large-scale-population-studies)

---

## Diabetes Research

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="diabetes_cohort.csv",
    proj_name="diabetes_study",
    start_date=datetime(2015, 6, 1),
    years=10,
    lookback=True,
    main_options={
        "demo": True,
        "bloods": True,  # HbA1c, glucose, lipids
        "drugs": True,  # Diabetes medications
        "bmi": True,  # BMI as comorbidity factor
        "smoking": True,  # Smoking status
    },
    testing=False,  # Real data for production study
)
```

---

## Cardiology Studies

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="cardiology_cases.csv",
    proj_name="cardiology_case_control",
    start_date=datetime(2018, 1, 1),
    years=7,
    lookback=True,
    main_options={
        "demo": True,
        "bloods": True,  # Cardiac biomarkers
        "drugs": True,  # Cardiac medications
        "diagnostics": True,  # Diagnoses and procedures
    },
    use_controls=True,
    treatment_control_ratio_n=1,  # 1:1 ratio
    testing=False,
)
```

---

## Pediatric Cohorts

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="pediatric_cohort.csv",
    proj_name="pediatric_study",
    start_date=datetime(2020, 1, 1),
    years=2,  # Shorter window for pediatric
    months=6,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,  # Growth metrics important in children
        "bloods": True,
    },
    testing=False,
)
```

---

## Large-Scale Population Studies

```python
from datetime import datetime
from pat2vec import config_class

config = config_class(
    treatment_doc_filename="population_cohort.csv",
    proj_name="population_study",
    start_date=datetime(2010, 1, 1),
    years=15,
    lookback=True,
    main_options={
        "demo": True,
        "bmi": True,
        "bloods": True,
        "drugs": True,
        "diagnostics": True,
        "smoking": True,
        "appointments": True,
        "core_02": True,
        "vte_status": True,
        "hosp_site": True,
        "core_resus": True,
        "news": True,
        "height": True,
        "weight": True,
    },
    prefetch_pat_batches=False,  # Reduce memory usage
    testing=False,
)
```
