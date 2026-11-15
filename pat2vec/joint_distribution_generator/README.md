# Joint Distribution Data Generator

Generates synthetic patient data that models the joint distribution of real clinical data.

## Overview

Two-phase approach:
1. **Analysis**: Load data and analyze statistical distributions
2. **Generation**: Sample from learned distributions for synthetic records

## Features

- Support for Legacy (Elasticsearch-based) and Epic database types
- Multiple synthesis methods (classical to deep learning):
  - **GaussianCopula** (default): Fast, reliable, preserves correlations
  - **TVAE**: Transformer-based VAE for complex patterns
  - **CTGAN**: Deep learning GAN for multi-modal distributions
  - **Copulas**: Multi-table copula modeling
- Marginal distribution Modeling (categorical/numeric)
- Correlation analysis between data sources
- Time pattern ANALYSIS
- Distribution fitting with goodness-of-fit metrics
- Temporal consistency in generated records

## Supported Synthesis Methods

| Method | Type | Recommended For | Install |
|--------|------|-----------------|---------|
| **GaussianCopula** (default) | Classical | Most use cases, fast & reliable | None needed |
| TVAE | Transformer/VAE | Complex tabular patterns | `pip install sdv` |
| CTGAN | Deep Learning GAN | Multi-modal distributions | `pip install sdv` |
| Copulas | Classical (multi-table) | Multi-table relationships | `pip install copulas` |

## Installation

```bash
# Base package (includes native GaussianCopula/default methods)
pip install pat2vec[joint_dist]

# Optional: SDV for advanced synthesis (TVAE, CTGAN, etc.)
pip install sdv

# Optional: Copulas for multi-table modeling
pip install copulas
```

## Usage

### Phase 1: Learning/Analysis

```python
from pat2vec.joint_distribution_generator import JointDistributionGenerator, DatabaseConfig, DatabaseType

config = DatabaseConfig(
    db_type=DatabaseType.LEGACY,
    db_path="patmaker_output.db",
)

generator = JointDistributionGenerator(config)
generator.connect()

df = generator.load_and_analyze()
results = generator.analyze_distributions()  # Learn distributions
fitting_results = generator.fit_distributions()  # Fit parametric models

# Results saved to output directory
output_dir = "model_output"
```

### Phase 2: Generation (Native Method - No Additional Install)

```python
cohort = generator.generate_synthetic_cohort(
    num_patients=100,
    records_per_patient=5,
)
generator.save_results(output_dir, cohort, output_format="json")
```

### Phase 2A: Generation with Advanced SDV Methods

#### GaussianCopula (Recommended Alternative)

```python
from pat2vec.joint_distribution_generator.sdvsynthesizers import SDVSynthesizer

synth = SDVSynthesizer(model="gaussian")  # or model="copula"
synth.fit(df)  # Use DataFrame from analysis phase
synthetic_data = synth.sample(num_rows=100)
```

#### TVAE (Transformer-based - Recommended for Complex Data)

```python
synth = SDVSynthesizer(model="tvae")
synth.fit(df)
synthetic_data = synth.sample(num_rows=100)
```

#### CTGAN (Deep Learning GAN)

```python
synth = SDVSynthesizer(model="ctgan")
synth.fit(df)
synthetic_data = synth.sample(num_rows=100)
```

### Output Formats

All generation methods support multiple output formats:

| Format | Description |
|--------|-------------|
| `"json"` | Nested patient structure with time ranges |
| `"csv"` | Flattened records per patient |
| `"db"` | SQLite database with tables per source |

```python
generator.save_results(output_dir, cohort, output_format="json")
generator.save_results(output_dir, cohort, output_format="csv")
generator.save_results(output_dir, cohort, output_format="db")
```

## Advanced Usage

### Filter by Tables

Generate only specific tables:

```python
cohort = generator.generate_synthetic_cohort(
    num_patients=50,
    source_tables=["observations", "basic_observations"],
)
```

### Exclude Annotation Tables

Skip annotation-specific tables:

```python
cohort = generator.generate_synthetic_cohort(
    num_patients=100,
    include_annotations=False,
)
```

## Architecture

```
pat2vec/joint_distribution_generator/
├── sdvsynthesizers/        # SDV integration (optional)
│   ├── __init__.py
│   ├── sdv_interface.py    # GaussianCopula, TVAE, CTGAN
│   └── copulas_synthesizer.py  # Multi-table copulas
├── cli/                    # CLI interface
├── data_models/            # Data models and schemas
├── database/               # Database loaders (base, legacy, epic)
├── generators/             # Main generation logic
├── sampling/               # Sampling methods
├── statistical_analysis/   # Classical distribution analysis
└── temporal_analysis/      # Temporal dependency modeling
```

## Statistics Methods Reference

### Native pat2vec Methods

- **Categorical**: Empirical probability from value counts
- **Numeric**: Gaussian fit (mean/std) with exponential fallback
- **Testing**: Kolmogorov-Smirnov goodness-of-fit

### SDV Methods (requires `pip install sdv`)

| Method | Algorithm | Pros |
|--------|-----------|------|
| GaussianCopula | Copulas + Gaussian | Fast, preserves correlations, robust |
| TVAE | Transformer VAE | Handles complex patterns, attention mechanisms |
| CTGAN | Deep Learning GAN | Best for multi-modal distributions |

### Copulas Methods (requires `pip install copulas`)

- **GaussianMultivariate**: Correlated normal distributions
- Good for multi-table relationships

## CLI Usage

```bash
# Analyze database and save model
python -m pat2vec.joint_distribution_generator.cli.cli analyze \
    --db-path patmaker_output.db \
    --db-type legacy \
    --output-dir model_output

# Generate synthetic data from saved model
python -m pat2vec.joint_distribution_generator.cli.cli generate \
    --config-path model_output/config*.json \
    --num-patients 100 \
    --records-per-patient 5 \
    --output-dir output_dir
```

## Dependencies

- **Core**: pandas, numpy, scipy (stdlib: sqlite3)
- **Optional SDV**: sdv (pip install)
- **Optional Copulas**: copulas (pip install)

## Citation

If using advanced SDV methods, please cite:

Patki, N., Wedge, R., & Veeramachaneni, K. (2016). The Synthetic Data Vault. IEEE DSAA.

```bibtex
@inproceedings{SDV,
  title={The Synthetic data vault},
  author={Patki, Neha and Wedge, Roy and Veeramanchaneni, Kalyan},
  booktitle={IEEE International Conference on Data Science and Advanced Analytics (DSAA)},
  year={2016},
  pages={399-410}
}
```
