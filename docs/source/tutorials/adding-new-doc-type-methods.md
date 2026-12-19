# Adding New Document Type Scoring Methods

This guide shows how to add new rule-based scoring methods to the doctype classification system.

## Overview

The doc type module currently supports **8 scoring methods**:
1. `description_patterns` - keyword-based metadata matching
2. `text_cues` - text keyword coverage scoring
3. `section_patterns` ⭐ NEW - structural header detection
4. `ngram_patterns` ⭐ NEW - semantic phrase matching
5. `document_type_headers` ⭐ NEW - document type headers
6. `clinical_patterns` ⭐ NEW - clinical terminology
7. `temporal_density` ⭐ NEW - date/time patterns
8. `abbreviation_density` ⭐ NEW - medical abbreviations

Each method is implemented as a Python module that:
- Takes a DataFrame with documents
- Returns scores for each document [0, 1]
- Is toggleable via configuration

## Adding a New Method: Step-by-Step

### Step 1: Create the Method Module

Create a new Python file in `pat2vec/pat2vec_semantic/doctype/`:

```python
"""Document type pattern detection for clinical documents.

Detects specific patterns for [METHOD TYPE]:
1. Pattern description
2. Another pattern type
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    import pandas as pd


def extract_method_name(text: str) -> list[str]:
    """Extract method name patterns from clinical text.

    Args:
        text: Document body text

    Returns:
        List of extracted pattern matches
    """
    if not isinstance(text, str) or len(text.strip()) == 0:
        return []

    # Define your patterns here
    patterns = [
        r"your_regex_pattern",
        # Add more patterns as needed
    ]

    results = []
    for pattern in patterns:
        matches = re.findall(pattern, text)
        results.extend(matches)

    return list(set(results))


def score_by_method_name(
    df: pd.DataFrame,
    query_name: str,
    definition: str = "",
    aliases: list[str] | None = None,
) -> dict[str, np.ndarray]:
    """Score documents based on method name detection.

    Args:
        df: Document DataFrame
        query_name: Query name for scoring context
        definition: Query definition text (unused in this example)
        aliases: List of query aliases

    Returns:
        Dict with 'method_name_score' key containing [0,1] scores
    """
    if aliases is None:
        aliases = []

    # Extract patterns for each document
    pattern_counts = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))
        matches = extract_method_name(text)

        # Score logic: more matches = higher score
        count = len(matches)

        if count == 0:
            score = 0.0
        elif count < 2:
            score = 0.3
        elif count < 5:
            score = 0.6 + (count - 2) * 0.1
        else:
            score = min(0.9 + (count - 5) * 0.05, 1.0)

        pattern_counts.append(score)

    return {"method_name_score": np.array(pattern_counts, dtype=np.float32)}
```

### Step 2: Register in rules.py

Edit `pat2vec/pat2vec_semantic/doctype/rules.py`:

```python
# Add to the function docstring
"""Compute all rule-based scores for a query.

Score methods are toggleable via config:
    - use_section_patterns: Enable section header detection
    - use_ngram_patterns: Enable n-gram pattern matching
    # ... existing methods ...
    - use_method_name: Enable method name detection  <-- Add this

All methods are disabled by default for benchmarking. Enable via config.

Returns individual scores and their combination.
"""

# Add import at top of compute_rule_scores function (after existing imports)
if use_method_name:
    from .module_name import score_by_method_name

    scores["method_name"] = score_by_method_name(
        df,
        query_name,
        definition=config.get("definition", ""),
        aliases=config.get("aliases", []),
    )["method_name_score"]

# Add to weights (with default value)
if use_method_name:
    weights["method_name"] = config.get("weight_method_name", 0.1)  # Default weight
```

### Step 3: Test the Method

```python
import pandas as pd
from pat2vec.pat2vec_semantic.doctype import classify_documents

# Create test data
df_test = pd.DataFrame(
    {
        "document_guid": ["doc1", "doc2"],
        "body_analysed": ["Text with your patterns", "Text without patterns"],
    }
)

# Enable new method
config = {"use_method_name": True, "weight_method_name": 0.2}

result_df, _ = classify_documents(df=df_test, queries=[query], config=config)

print(result_df["doctype_score__your_query"].values)
```

---

## Example: Adding Temporal Density Method

Here's a real example from the codebase:

```python
# textual_patterns.py — a real module in the codebase. The functions below
# are simplified versions; the real score_by_temporal_density also accepts
# a date_patterns argument for custom regex patterns.
def detect_temporal_markers(text: str) -> dict[str, Any]:
    """Detect temporal markers in text."""
    if not isinstance(text, str):
        return {"dates_found": [], "date_count": 0}

    date_patterns = [
        r"\d{2}/\d{2}/\d{4}",  # DD/MM/YYYY
        r"\d{4}-\d{2}-\d{2}",  # YYYY-MM-DD
    ]

    all_dates = []
    for pattern in date_patterns:
        matches = re.findall(pattern, text)
        all_dates.extend(matches)

    return {"dates_found": list(set(all_dates)), "date_count": len(set(all_dates))}


def score_by_temporal_density(
    df: pd.DataFrame,
    query_name: str,
) -> dict[str, np.ndarray]:
    """Score documents based on temporal marker density."""
    scores = []
    for _, row in df.iterrows():
        text = str(row.get("body_analysed", ""))

        temporal_info = detect_temporal_markers(text)
        date_count = temporal_info["date_count"]

        if date_count == 0:
            score = 0.0
        elif date_count < 2:
            score = 0.2
        elif date_count < 5:
            score = 0.4 + (date_count - 2) * 0.1
        else:
            score = min(0.7 + (date_count - 5) * 0.05, 0.9)

        scores.append(score)

    return {"temporal_score": np.array(scores)}
```

---

## Performance Considerations

### 1. Vectorization vs Iteration

**Slow: iterate with iterrows()**
```python
for _, row in df.iterrows():
    process(row)
```

**Faster: use pandas apply()**
```python
df.apply(lambda row: process(row), axis=1)
```

### 2. Caching
Use the existing embedding cache for expensive computations:

```python
from .embed import DenseEmbedder

def score_expensive_method(df, ...):
    # Use cached results if available
    pass
```

### 3. Early Returns
```python
if not isinstance(text, str) or len(text.strip()) == 0:
    return []  # Fast exit for empty/invalid text
```

---

## Testing Strategy

### Unit Test Template

```python
import pytest
from pat2vec.pat2vec_semantic.doctype.module_name import score_by_method_name


@pytest.fixture
def sample_df():
    return pd.DataFrame(
        {
            "document_guid": ["doc1", "doc2"],
            "body_analysed": ["Text with pattern matching", "Text without patterns"],
        }
    )


class TestMethodScoring:
    def test_returns_valid_scores(self, sample_df):
        scores = score_by_method_name(sample_df, "test_query")

        assert "method_name_score" in scores
        assert len(scores["method_name_score"]) == 2
        assert all(0 <= s <= 1 for s in scores["method_name_score"])

    def test_empty_text(self):
        df = pd.DataFrame({"body_analysed": ["", None, "Valid text"]})

        scores = score_by_method_name(df, "test_query")

        assert scores["method_name_score"][0] == 0.0
        assert scores["method_name_score"][2] > 0.0

    def test_high_count_scores_higher(self):
        df = pd.DataFrame(
            {
                "body_analysed": [
                    "Short text",  # Low count
                    "Long text with many pattern matches" * 10,  # High count
                ]
            }
        )

        scores = score_by_method_name(df, "test_query")

        assert scores["method_name_score"][1] > scores["method_name_score"][0]
```

### Integration Test

```python
def test_method_integrated_in_pipeline():
    from pat2vec.pat2vec_semantic.doctype import DocTypeQuery

    query = DocTypeQuery(name="test", definition="Test query")

    result_df, _ = classify_documents(
        df=df_test, queries=[query], config={"use_method_name": True}
    )

    assert "doctype_score__test" in result_df.columns
```

---

## Integration Checklist

When adding a new method:

- [ ] Module file created at `pat2vec/pat2vec_semantic/doctype/module_name.py`
- [ ] Scoring function named `score_by_method_name` returning `{method_name_score}`
- [ ] Method registered in `rules.py` with toggles
- [ ] Default weight set (0.1 for most methods)
- [ ] Unit tests passing
- [ ] Integration test passing
- [ ] Syntax validated: `python -c "import ast; ast.parse(open(...).read())"`
- [ ] Lint checks pass: `ruff check pat2vec/pat2vec_semantic/doctype/module_name.py`

---

## Common Patterns

### Multiple Pattern Types

```python
CLINICAL_PATTERNS = {
    "medication": [r"\bparacetamol\b", r"\baspirin\b"],
    "procedure": [r"biopsy", r"resection"],
    "laboratory": [r"(?:ALT|AST|ALP)", r"(?:WBC|RBC)"],
}


def count_category_matches(text, category):
    patterns = CLINICAL_PATTERNS[category]
    return sum(len(re.findall(p, text)) for p in patterns)
```

### Threshold-Based Scoring

```python
# Score based on absolute thresholds (no percentile normalization needed)
if section_count >= 4:
    score = 1.0
elif section_count >= 2:
    score = 0.85
else:
    score = 0.0
```

### Combined Scoring (AND/OR logic)

```python
# AND: require both conditions
has_section = len(sections) > 2
has_keywords = keyword_count > 3

score = (
    1.0 if has_section and has_keywords else 0.5 if has_section or has_keywords else 0.0
)

# OR: either condition sufficient
score = 1.0 if has_section or has_keywords else 0.0
```

---

## See Also

- [Rule-Based Scoring Methods](rule-based-scoring.md) - Method documentation
- [Architecture & Pipeline](../Architecture-and-Pipeline.md) - System design
