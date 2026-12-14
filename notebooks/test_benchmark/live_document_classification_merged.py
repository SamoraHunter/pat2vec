"""Live Document Query Classification Using Merged Batch Output.

Run this cell to classify documents from your pat2vec merged batch output
(e.g., docs_mct_epr.csv, docs_pat_batch.csv).

This uses the actual merged batch dataframes that result from pat2vec's
batch processing pipeline.
"""

import os

os.chdir(os.path.dirname(os.path.abspath(__file__)))

import pandas as pd

# =============================================================================
# 1. LOAD MERGED BATCH OUTPUT DATAFRAME
# =============================================================================

# Replace this with your actual merged batch CSV path
df = pd.read_csv("doc_vec_benchmark/pat2vec_document_classification_benchmark.csv")

print(f"Loaded merged batch DataFrame: {len(df):,} documents")
print(f"\nDataFrame shape: {df.shape}")
print(f"Columns: {list(df.columns)}")

# Check required columns exist
required_cols = ["body_analysed"]
missing_cols = [c for c in required_cols if c not in df.columns]
if missing_cols:
    print(f"\nERROR: Missing required columns: {missing_cols}")
else:
    print("\n[OK] Required columns present")

# Check ground truth labels (optional, for evaluation)
if "ground_truth_label" in df.columns:
    class_dist = df["ground_truth_label"].value_counts().sort_index()
    print("\n=== GROUND TRUTH CLASS DISTRIBUTION ===")
    for label, count in class_dist.items():
        pct = count / len(df) * 100
        print(f"{label:30s}: {count:,} ({pct:.2f}%)")

# =============================================================================
# 2. STRATIFIED TRAIN/TEST SPLIT (prevents data leakage)
# =============================================================================

if "ground_truth_label" in df.columns:
    from sklearn.model_selection import train_test_split

    train_df, test_df = train_test_split(
        df,
        test_size=0.2,
        random_state=42,
        stratify=df["ground_truth_label"],
    )

    print(f"\nTrain set: {len(train_df):,} documents")
    print(f"Test set:  {len(test_df):,} documents")
else:
    train_df = df.copy()
    test_df = df.copy()

# =============================================================================
# 3. TRAIN DOCUMENT CLASSIFIER
# =============================================================================

from pat2vec.pat2vec_semantic.document_classification import DocumentClassifier

print("\nTraining DocumentClassifier (all-MiniLM-L6-v2)...")
clf = DocumentClassifier(model_name="all-MiniLM-L6-v2", force_cpu=True)

if "ground_truth_label" in train_df.columns:
    clf.fit(train_df, text_column="body_analysed", label_column="ground_truth_label")
    print("[OK] Trained with ground truth labels (supervised)")
else:
    class_descriptions = {
        "EMERGENCY_DEPARTMENT_NOTE": "Acute care visit documentation",
        "RADIOLOGY_REPORT": "Medical imaging interpretation reports",
        "PATHOLOGY_REPORT": "Laboratory analysis of tissue specimens",
        "NURSING_PROGRESS_NOTE": "Continuous patient care documentation",
    }
    clf.fit_zero_shot(class_descriptions)
    print("[OK] Zero-shot learning (no training labels used)")

# =============================================================================
# 4. GENERATE PREDICTIONS
# =============================================================================

predictions = clf.predict(test_df)

if "ground_truth_label" in test_df.columns:
    y_true = test_df["ground_truth_label"]
    y_pred = predictions["predicted_class"]

# =============================================================================
# 5. CALCULATE METRICS (only if ground truth available)
# =============================================================================

if "ground_truth_label" in test_df.columns:
    from sklearn.metrics import (
        accuracy_score,
        classification_report,
        f1_score,
        precision_score,
        recall_score,
    )

    accuracy = accuracy_score(y_true, y_pred) * 100
    precision = (
        precision_score(y_true, y_pred, average="weighted", zero_division=0) * 100
    )
    recall = recall_score(y_true, y_pred, average="weighted", zero_division=0) * 100
    f1 = f1_score(y_true, y_pred, average="weighted", zero_division=0) * 100

    random_baseline = 100.0 / len(df["ground_truth_label"].unique())
    majority_class_pct = df["ground_truth_label"].value_counts().max() / len(df) * 100

    print("\n" + "=" * 60)
    print("=== LIVE DOCUMENT QUERY CLASSIFICATION RESULTS ===")
    print("=" * 60)

    print(f"\nAccuracy: {accuracy:.2f}% PASS vs random ({random_baseline:.2f}%)")
    print(f"Precision: {precision:.2f}%")
    print(f"Recall: {recall:.2f}%")
    print(f"F1-Score: {f1:.2f}%")

    report = classification_report(y_true, y_pred, output_dict=True)
    print("\n--- PER-CLASS METRICS ---")
    for label in sorted(set(y_true)):
        if label in report:
            p = report[label]["precision"] * 100
            r = report[label]["recall"] * 100
            f = report[label]["f1-score"] * 100
            print(f"{label:30s}: P={p:.1f}% R={r:.1f}% F1={f:.1f}%")

# =============================================================================
# 6. INSPECT SAMPLE PREDICTIONS
# =============================================================================

result_df = test_df.copy()
result_df["predicted_class"] = predictions["predicted_class"].values

if "confidence" in predictions:
    result_df["confidence"] = predictions["confidence"]

print("\n--- SAMPLE PREDICTIONS (first 10) ---")
for _idx, row in result_df.head(10).iterrows():
    if "ground_truth_label" in test_df.columns:
        symbol = (
            "OK" if row["ground_truth_label"] == row["predicted_class"] else "WRONG"
        )
        print(
            f"{symbol} {row['predicted_class']:20s} | GT: {row['ground_truth_label']}",
        )
    else:
        print(f"PRED {row['predicted_class']:25s}")

# =============================================================================
# 7. PRODUCTION USE - CLASSIFY NEW BATCHES
# =============================================================================

print("\n--- USAGE FOR LIVE PROJECT ---")
print("Classify new merged batch documents:")
print(
    """
new_df = pd.read_csv("merged_batches/docs_mct_epr.csv")
predictions = clf.predict(new_df)
new_df["predicted_class"] = predictions["predicted_class"].values
new_df.to_csv("docs_with_predictions.csv", index=False)
""",
)
