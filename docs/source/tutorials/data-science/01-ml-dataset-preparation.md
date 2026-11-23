# Tutorial 5: Machine Learning Dataset Preparation

## Learning Objectives

By the end of this tutorial, you will be able to:

1. Construct analytical feature matrices from pat2vec outputs
2. Prepare data for binary classification machine learning models
3. Applytrain/test splitting strategies appropriate for clinical data
4. Implement cross-validation for longitudinal patient records

**Prerequisites:**
- Complete [Tutorial 3](03-batch-processing.md) or have working batch processing
- Basic understanding of scikit-learn concepts

---

## Overview: From Clinical Features to ML Dataset

pat2vec generates raw clinical data that needs transformation for machine learning:

```
Raw EHR → pat2vec Extraction → Patient Feature Matrix → ML-ready Dataset
                                             ↓
                                    - Handle missing values
                                    - Encode categorical variables
                                    - Scale numerical features
                                    - Split train/test properly
                                     (considering patient IDs!)
```

---

## Part 1: Loading pat2vec Output

### Option A: Load from Database (Recommended)

```python
from pat2vec import get_all_features, config_class

# Re-create config with same project settings
config = config_class(
    proj_name="diabetes_study",
    storage_backend="database",
    db_connection_string="sqlite:///diabetes_study.db",
)

# Get feature matrix from database
feature_df = get_all_features(config)
print(f"Feature matrix shape: {feature_df.shape}")
print(f"\nFeatures available:\n{list(feature_df.columns[:20])}")
```

### Option B: Load from CSV Export

```python
import pandas as pd

# If you exported the feature matrix previously
feature_df = pd.read_csv("patient_features.csv")
print(f"Loaded {len(feature_df)} patient records")
```

---

## Part 2: Data Inspection and Quality Check

### Check for Missing Values

```python
import pandas as pd

# Calculate missing percentage per column
missing_pct = feature_df.isnull().mean() * 100
missing_summary = pd.DataFrame(
    {"total_missing": feature_df.isnull().sum(), "percent_missing": missing_pct}
).sort_values("percent_missing", ascending=False)

print("Top 10 columns with most missing data:")
print(missing_summary.head(10))
```

### Handle Missing Values Strategy

```python
from sklearn.impute import SimpleImputer
import numpy as np

# Identify numeric and categorical columns
numeric_cols = feature_df.select_dtypes(include=["float64", "int64"]).columns
categorical_cols = feature_df.select_dtypes(include=["object"]).columns

print(f"Numeric columns: {len(numeric_cols)}")
print(f"Categorical columns: {len(categorical_cols)}")

# Strategy 1: Simple mean imputation for numeric
imputer_numeric = SimpleImputer(strategy="mean")
features_numeric = feature_df[numeric_cols].copy()

# Strategy 2: Forward fill + backward fill for time series data
if "time_window_start" in feature_df.columns:
    feature_df = feature_df.sort_values(["client_idcode", "time_window_start"])
    feature_df = feature_df.groupby("client_idcode").ffill().bfill()
```

### Check Data Distribution

```python
import matplotlib.pyplot as plt

# Plot distribution of key clinical features
numeric_features = ["age_mean", "bmi_mean", "glucose_mean"]

for col in numeric_features:
    if col in feature_df.columns:
        plt.figure(figsize=(10, 4))
        feature_df[col].hist(bins=50)
        plt.title(f"Distribution of {col}")
        plt.xlabel(col)
        plt.ylabel("Count")
        plt.show()
```

---

## Part 3: Feature Engineering for ML

### Creating Target Variable

```python
# Example: Predict diabetes risk based on patient features

# Option A: Create target from diagnosis codes
feature_df["has_diabetes"] = feature_df["client_idcode"].apply(
    lambda x: 1 if any(cui == "E11" for cui in get_diagnosis_cuis_for_patient(x)) else 0
)

# Option B: Use ICD-10 diagnosis column
if "icd10_code" in feature_df.columns:
    feature_df["diabetes_flag"] = (
        feature_df["icd10_code"].str.contains("E11", na=False)
    ).astype(int)

# Check class balance
print(f"Class distribution:\n{feature_df['diabetes_flag'].value_counts()}")
```

### Feature Scaling

```python
from sklearn.preprocessing import StandardScaler, MinMaxScaler

# Select features for model (avoid identifier columns)
feature_cols = [
    col
    for col in feature_df.columns
    if col not in ["client_idcode", "time_window_start", "diagnosis_date"]
]

X = feature_df[feature_cols].copy()

# Handle remaining missing values
X = X.fillna(X.mean())

# Scale features (StandardScaler or MinMaxScaler)
scaler = StandardScaler()
X_scaled = scaler.fit_transform(X)

print(f"Scaled features shape: {X_scaled.shape}")
```

### Feature Selection

```python
from sklearn.feature_selection import SelectKBest, f_classif

# Select top k features based on statistical tests
k_best = 50  # Select top 50 features
selector = SelectKBest(score_func=f_classif, k=k_best)
X_selected = selector.fit_transform(X_scaled, y)

selected_features = X.columns[selector.get_support()]
print(f"Selected {len(selected_features)} features:")
for feat in list(selected_features)[:10]:
    print(f"  - {feat}")
```

---

## Part 4: Train/Test Splitting Strategy

### ⚠️ Critical: Proper Patient-Level Splitting!

**Wrong approach (data leakage)**:
```python
# DON'T do this! Mixes same patient's different time windows
from sklearn.model_selection import train_test_split

X_train, X_test = train_test_split(feature_df, test_size=0.2)
```

**Correct approach (patient-level split)**:
```python
import numpy as np
from sklearn.model_selection import train_test_split

# Get unique patients first
unique_patients = feature_df["client_idcode"].unique()

# Split patients, not records
train_patients, test_patients = train_test_split(
    unique_patients,
    test_size=0.2,
    random_state=42,
    stratify=None,  # If you have class labels, use stratify=y_labels
)

print(f"Training patients: {len(train_patients)}")
print(f"Test patients: {len(test_patients)}")

# Now create actual train/test dataframes
train_df = feature_df[feature_df["client_idcode"].isin(train_patients)]
test_df = feature_df[feature_df["client_idcode"].isin(test_patients)]

print(f"Training records: {len(train_df)}")
print(f"Test records: {len(test_df)}")
```

### Time-Aware Splitting (Temporal Validation)

```python
# For time series prediction, split by time
if "time_window_start" in feature_df.columns:
    # Convert to datetime
    feature_df["start_date"] = pd.to_datetime(feature_df["time_window_start"])

    # Sort by date
    feature_df = feature_df.sort_values("start_date")

    # Split by time (e.g., use first 80% for training)
    split_idx = int(len(feature_df) * 0.8)

    train_df = feature_df.iloc[:split_idx]
    test_df = feature_df.iloc[split_idx:]

    print(
        f"Train period: {train_df['start_date'].min()} to {train_df['start_date'].max()}"
    )
    print(
        f"Test period: {test_df['start_date'].min()} to {test_df['start_date'].max()}"
    )
```

---

## Part 5: Building ML Dataset

### Complete Data Preparation Pipeline

```python
import pandas as pd
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.impute import SimpleImputer
from sklearn.model_selection import train_test_split
import numpy as np


def prepare_ml_dataset(feature_df, target_column="target"):
    """
    Prepare pat2vec output for machine learning

    Args:
        feature_df: DataFrame from get_all_features()
        target_column: Name of the target variable column

    Returns:
        X_train, X_test, y_train, y_test, feature_names
    """

    # Step 1: Remove identifier columns
    exclude_cols = [
        "client_idcode",
        "time_window_start",
        "time_window_end",
        "patient_vector",
    ]
    feature_cols = [
        col
        for col in feature_df.columns
        if col not in exclude_cols and col != target_column
    ]

    # Step 2: Handle missing values
    X = feature_df[feature_cols].copy()
    y = (
        feature_df[target_column].copy()
        if target_column in feature_df.columns
        else None
    )

    # Fill missing with column means (numeric) or mode (categorical)
    imputer = SimpleImputer(strategy="mean")
    X_imputed = pd.DataFrame(imputer.fit_transform(X), columns=X.columns)

    # Step 3: Encode categorical variables
    le = LabelEncoder()
    for col in X_imputed.select_dtypes(include=["object"]).columns:
        X_imputed[col] = le.fit_transform(X_imputed[col].astype(str))

    # Step 4: Scale features
    scaler = StandardScaler()
    X_scaled = pd.DataFrame(scaler.fit_transform(X_imputed), columns=X_imputed.columns)

    # Step 5: Patient-level train/test split
    if "client_idcode" in feature_df.columns:
        unique_patients = feature_df["client_idcode"].unique()
        train_pats, test_pats = train_test_split(
            unique_patients, test_size=0.2, random_state=42
        )

        train_idx = feature_df[feature_df["client_idcode"].isin(train_pats)].index
        test_idx = feature_df[feature_df["client_idcode"].isin(test_pats)].index

        X_train = X_scaled.loc[train_idx]
        X_test = X_scaled.loc[test_idx]

        if y is not None:
            y_train = y.loc[train_idx]
            y_test = y.loc[test_idx]
    else:
        # Fallback: standard split (only if patient IDs aren't available)
        X_train, X_test, y_train, y_test = train_test_split(
            X_scaled, y, test_size=0.2, random_state=42
        )

    return X_train, X_test, y_train, y_test, list(X_scaled.columns)


# Use the function
X_train, X_test, y_train, y_test, feature_names = prepare_ml_dataset(feature_df)
print(f"\nTraining set: {X_train.shape}")
print(f"Test set: {X_test.shape}")
```

---

## Part 6: Cross-Validation for Clinical Data

### Stratified K-Fold (Patient-Aware)

```python
from sklearn.model_selection import StratifiedKFold, cross_val_score
from sklearn.linear_model import LogisticRegression

# Create patient-to-label mapping (one label per patient)
patient_labels = feature_df.groupby("client_idcode")[target_column].first()

X_patients = feature_df.groupby("client_idcode").mean()
y_patients = patient_labels.values

# Stratified k-fold with patient data
skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)

model = LogisticRegression(max_iter=1000)
scores = cross_val_score(model, X_patients, y_patients, cv=skf)

print(f"Cross-validation scores: {scores}")
print(f"Mean CV score: {scores.mean():.3f} (+/- {scores.std() * 2:.3f})")
```

### Time Series Cross-Validation

```python
from sklearn.model_selection import TimeSeriesSplit

if "time_window_start" in feature_df.columns:
    tscv = TimeSeriesSplit(n_splits=5)

    # Prepare time-based features
    X_ts = X_scaled.copy()
    X_ts["date"] = pd.to_datetime(feature_df["time_window_start"])

    for fold, (train_idx, test_idx) in enumerate(tscv.split(X_ts)):
        print(f"Fold {fold}: Train {len(train_idx)}, Test {len(test_idx)}")
```

---

## Part 7: Model Training Example

```python
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    roc_auc_score,
    confusion_matrix,
)

# Train model
model = RandomForestClassifier(
    n_estimators=100,
    max_depth=10,
    random_state=42,
    class_weight="balanced",  # Handle class imbalance
)
model.fit(X_train, y_train)

# Make predictions
y_pred = model.predict(X_test)
y_pred_proba = model.predict_proba(X_test)[:, 1]

# Calculate metrics
print("Test Set Performance:")
print(f"  Accuracy: {accuracy_score(y_test, y_pred):.3f}")
print(f"  Precision: {precision_score(y_test, y_pred, zero_division=0):.3f}")
print(f"  Recall: {recall_score(y_test, y_pred, zero_division=0):.3f}")
print(f"  F1 Score: {f1_score(y_test, y_pred, zero_division=0):.3f}")

if len(np.unique(y_test)) > 1:
    print(f"  AUC-ROC: {roc_auc_score(y_test, y_pred_proba):.3f}")

# Confusion matrix
print("\nConfusion Matrix:")
print(confusion_matrix(y_test, y_pred))
```

---

## Part 8: save and Export ML Dataset

### Save Train/Test Split for Reproducibility

```python
import pickle

# Save preprocessing artifacts
artifacts = {
    "scaler": scaler,
    "imputer": imputer,
    "feature_names": feature_names,
    "label_encoder": le if "le" in locals() else None,
}

with open("ml_artifacts.pkl", "wb") as f:
    pickle.dump(artifacts, f)

# Save train/test data
train_df.to_csv("ml_train_data.csv", index=False)
test_df.to_csv("ml_test_data.csv", index=False)

print("ML dataset and artifacts saved!")
```

### Load for Future Use

```python
import joblib

# Load saved preprocessing pipeline
artifacts = joblib.load("ml_artifacts.pkl")
scaler = artifacts["scaler"]

# Apply to new data
X_new_scaled = scaler.transform(X_new)
y_pred_new = model.predict(X_new_scaled)
```

---

## Troubleshooting

### Issue 1: Data Leakage (Too High Accuracy)

**Symptom**: Model performs unrealistically well on test set

**Solution**:
- Verify train/test split is patient-level, not record-level
- Check that you're not using future information
- Ensure target variable isn't derived from features in the same time window

### Issue 2: Class Imbalance

```python
from scipy import stats

print(f"Class distribution:\n{y_train.value_counts()}")

# Solution 1: Class weights (built into many algorithms)
model = RandomForestClassifier(class_weight="balanced")

# Solution 2: SMOTE oversampling
# from imblearn.over_sampling import SMOTE
# smote = SMOTE(random_state=42)
# X_resampled, y_resampled = smote.fit_resample(X_train, y_train)
```

### Issue 3: Temporal Data Leakage

```python
# Always verify temporal alignment:
print(f"Train max date: {X_train.index.max() if hasattr(X_train, 'index') else 'N/A'}")
print(f"Test min date: {X_test.index.min() if hasattr(X_test, 'index') else 'N/A'}")

# For patient-level splitting with time windows:
assert train_df["start_date"].max() <= test_df["start_date"].min(), (
    "DATA LEAKAGE DETECTED!"
)
```

---

## Next Steps

After preparing your ML dataset:

- **Model Training**: See scikit-learn documentation for algorithm selection
- **Hyperparameter Tuning**: Use GridSearchCV or RandomizedSearchCV
- **Feature Importance**: Analyze which clinical features matter most

### Key Reference Functions
```python
# Load data from pat2vec
feature_df = get_all_features(config)

# Prepare for ML
X_train, X_test, y_train, y_test, features = prepare_ml_dataset(feature_df)

# Save artifacts
joblib.dump(scaler, "scaler.pkl")
train_df.to_csv("ml_train.csv", index=False)
```
