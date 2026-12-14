"""Live Document Query Classification Benchmark - Production Ready

This module provides standalone code to run document classification benchmarks
on your live project data using pat2vec's DocumentClassifier.

Usage: Run in a Jupyter notebook or Python script
"""

import os

os.chdir(os.path.dirname(os.path.abspath(__file__)))
print(f"Working directory: {os.getcwd()}")

# =============================================================================
# 1. LOAD YOUR LIVE PROJECT DATA
# =============================================================================

import pandas as pd

# Replace this path with your actual live project CSV location
df = pd.read_csv("doc_vec_benchmark/pat2vec_document_classification_benchmark.csv")
print(f"Loaded {len(df):,} documents from benchmark dataset")

# Check ground truth distribution
class_dist = df["ground_truth_label"].value_counts().sort_index()
print("\n=== GROUND TRUTH CLASS DISTRIBUTION ===")
for label, count in class_dist.items():
    pct = count / len(df) * 100
    print(f"{label:30s}: {count:,} ({pct:.2f}%)")

# =============================================================================
# 2. STRATIFIED TRAIN/TEST SPLIT (prevents data leakage)
# =============================================================================

from sklearn.model_selection import train_test_split

train_df, test_df = train_test_split(
    df,
    test_size=0.2,
    random_state=42,
    stratify=df["ground_truth_label"],
)

print(f"\nTrain set: {len(train_df):,} documents")
print(f"Test set:  {len(test_df):,} documents")

# =============================================================================
# 3. TRAIN DOCUMENT CLASSIFIER (pat2vec's DocumentClassifier)
# =============================================================================

from pat2vec.pat2vec_semantic.document_classification import DocumentClassifier

print("\nTraining DocumentClassifier (all-MiniLM-L6-v2)...")
clf = DocumentClassifier(model_name="all-MiniLM-L6-v2", force_cpu=True)
clf.fit(train_df, text_column="body_analysed", label_column="ground_truth_label")

# Generate predictions on held-out test set
predictions = clf.predict(test_df)

# =============================================================================
# 4. CALCULATE COMPREHENSIVE METRICS
# =============================================================================

from sklearn.metrics import (
    accuracy_score,
    classification_report,
    f1_score,
    precision_score,
    recall_score,
)

y_true = test_df["ground_truth_label"]
y_pred = predictions["predicted_class"]

accuracy = accuracy_score(y_true, y_pred) * 100
precision = precision_score(y_true, y_pred, average="weighted", zero_division=0) * 100
recall = recall_score(y_true, y_pred, average="weighted", zero_division=0) * 100
f1 = f1_score(y_true, y_pred, average="weighted", zero_division=0) * 100

# Baselines for comparison
random_baseline = 100.0 / len(class_dist)
majority_class_pct = class_dist.max() / len(df) * 100

print("\n" + "=" * 60)
print("=== LIVE DOCUMENT QUERY CLASSIFICATION RESULTS ===")
print("=" * 60)

print("\n--- MAIN METRICS (Test Set) ---")
status_acc = "PASS" if accuracy >= random_baseline else "FAIL"
status_pre = "PASS" if precision >= random_baseline else "FAIL"
status_rec = "PASS" if recall >= random_baseline else "FAIL"
status_f1 = "PASS" if f1 >= random_baseline else "FAIL"

print(
    f"Accuracy:     {accuracy:.2f}% {status_acc} vs random baseline ({random_baseline:.2f}%)",
)
print(f"Precision:    {precision:.2f}% {status_pre} vs random baseline")
print(f"Recall:       {recall:.2f}% {status_rec} vs random baseline")
print(f"F1-Score:     {f1:.2f}% {status_f1} vs random baseline")

print("\n--- BASELINE COMPARISON ---")
print(f"Majority class: {majority_class_pct:.2f}%")
improvement = (
    (accuracy - majority_class_pct) / majority_class_pct * 100
    if majority_class_pct > 0
    else 0
)
print(f"Improvement over majority: {improvement:+.1f}%")

# =============================================================================
# 5. PER-CLASS METRICS
# =============================================================================

report = classification_report(y_true, y_pred, output_dict=True)

print("\n--- PER-CLASS METRICS ---")
for label in sorted(set(y_true)):
    if label in report:
        p = report[label]["precision"] * 100
        r = report[label]["recall"] * 100
        f = report[label]["f1-score"] * 100
        support = report[label]["support"]
        status_label = "PASS" if f >= random_baseline else "FAIL"
        print(
            f"{label:30s}: P={p:.1f}% R={r:.1f}% F1={f:.1f}% ({status_label}) support: {support}",
        )

# =============================================================================
# 6. SAMPLE PREDICTIONS WITH CONFIDENCE
# =============================================================================

result_df = test_df.copy()
result_df["predicted_class"] = predictions["predicted_class"].values
if "confidence" in predictions:
    result_df["confidence"] = predictions["confidence"]

print("\n--- SAMPLE PREDICTIONS (first 10) ---")
correct_count = 0
for _idx, row in result_df.head(10).iterrows():
    correct = row["ground_truth_label"] == row["predicted_class"]
    correct_count += int(correct)
    symbol = "OK" if correct else "WRONG"
    conf_val = "N/A"
    if "confidence" in result_df.columns:
        try:
            conf_val = f"{row['confidence']:.3f}"
        except:
            pass
    print(
        f"{symbol} {row['predicted_class']:20s} | GT: {row['ground_truth_label']:25s} conf={conf_val}",
    )

print(f"\nSample accuracy: {correct_count}/10 ({correct_count * 10:.1f}%)")

# =============================================================================
# 7. FINAL SUMMARY
# =============================================================================

from sklearn.metrics import confusion_matrix

cm = confusion_matrix(y_true, y_pred)
diag_sum = cm.trace()
total = cm.sum()

print("\n" + "=" * 60)
print("=== FINAL SUMMARY ===")
print("=" * 60)
print(f"Total test documents:  {len(test_df):,}")
print(f"Overall accuracy:      {accuracy:.2f}%")
print(f"Macro F1-score:        {report['macro avg']['f1-score'] * 100:.2f}%")
print(f"Weighted F1-score:     {report['weighted avg']['f1-score'] * 100:.2f}%")

threshold = 80.0
status = "PASS" if accuracy >= threshold else "BELOW THRESHOLD"
print(f"\nTarget: {threshold}%")
print(f"Status: {status}")
print(
    f"\nConfusion Matrix Correctness: {diag_sum}/{total} ({diag_sum / total * 100:.2f}%)",
)
