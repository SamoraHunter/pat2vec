# Command-Line Interface (CLI)

pat2vec ships with a command-line interface built on `click` and `rich`.
The CLI is invoked as a Python module:

```bash
python -m pat2vec.cli --help
python -m pat2vec.cli --version
```

> **Note**: The package does not register a `pat2vec` console command, so
> always use `python -m pat2vec.cli ...`.

## Available Commands

| Command | Purpose | Status |
|---------|---------|--------|
| `validate` | Validate a JSON/YAML configuration file against the pat2vec configuration schema | Working |
| `dry-run` | Preview the execution plan (enabled features, cohort) without extracting data | Working |
| `status` | Show version, Python version, default storage backend, and database schema status | Working |
| `migrate` | Apply pending database migrations | Requires PostgreSQL (see below) |
| `setup` | Interactive wizard that writes a starter `pat2vec_config.py` | Interactive |
| `validate-config` | Check that a project's `pat2vec_config.py` imports without errors | Works with files created by `setup` |
| `csv-processor` | Add deterministic primary keys to CSV files and generate SQL schemas | See [CSV Processor Guide](CSV-Processor-Guide.md) |
| `changelog` | Generate a changelog from git commits since the last tag | Not yet functional (see Known Limitations) |
| `run` | Execute a full extraction workflow from a config file | Not yet functional (see Known Limitations) |

## Configuration Files for `validate` and `dry-run`

`validate` and `dry-run` accept JSON or YAML files matching the
`ConfigSchema` used by `pat2vec.util.config_schema`. Minimal example
(`config.json`):

```json
{
  "proj_name": "my_analysis",
  "treatment_doc_filename": "cohort.csv",
  "time_windows": {"start_date": "2020-01-01", "years": 5, "lookback": true},
  "main_options": {"demo": true, "bmi": true, "bloods": true},
  "operational": {"testing": true}
}
```

Run them from the directory that contains the cohort file referenced by
`treatment_doc_filename`:

```bash
python -m pat2vec.cli validate -c config.json
python -m pat2vec.cli dry-run -c config.json
```

Both commands fail with a validation error if the treatment document (patient
cohort) file does not exist relative to the working directory.

The `run`/`validate`/`dry-run` configuration format (`ConfigSchema`) is
distinct from the flat `config_class` object used by the Python API. See the
[Configuration Reference](tutorials/config-reference.md) for the Python-side
options.

## `status`

```bash
python -m pat2vec.cli status
```

Prints the installed version, Python version, and default storage backend,
then reports the database schema version from the status database
(`pat2vec/cache/status.db` by default; override with the `STATUS_DB_PATH`
environment variable). If the status database does not exist yet, the command
reports this as a warning and still completes.

## `migrate`

```bash
python -m pat2vec.cli migrate -e "postgresql://user:password@localhost:5432/mydb"
```

The engine URL must be provided with `-e`/`--engine-url`. The bundled v0.4.0
migration script uses PostgreSQL DDL (`CREATE SCHEMA`, `SERIAL`,
`TIMESTAMP WITH TIME ZONE`), so this command targets PostgreSQL databases.

## `setup` and `validate-config`

`setup` is an interactive wizard that writes a starter `pat2vec_config.py`
into a project directory (`-p`, default: current directory):

```bash
python -m pat2vec.cli setup -p /path/to/project
python -m pat2vec.cli validate-config -p /path/to/project
```

The generated `pat2vec_config.py` is a simple Python dictionary (deployment
mode, database backend, MedCAT toggle, time window, feature flags). It is a
starting point for editing; it is not the JSON/YAML `ConfigSchema` format
accepted by `validate` and `dry-run`.

## CSV Processing

The CSV processor has its own documented command-line interface:

```bash
python -m pat2vec.util.csv_processor /path/to/csv/folder
```

See the [CSV Processor Guide](CSV-Processor-Guide.md) for all options.

## Known Limitations

- **`run` is not yet functional.** It passes the validated `ConfigSchema` to
  the pipeline entry point in a way the current `main` orchestrator does not
  accept, and the schema-based configuration format is not yet bridged to the
  `config_class` object the pipeline consumes. Until this is fixed, run
  extractions through the Python API (`config_class` + `main`) as shown in
  the [Getting Started](getting-started/index.md) guide.
- **`changelog` is not yet functional.** It depends on a
  `pat2vec.util.generate_changelog` module that is not part of the package.
- The `dry-run` success message suggests `pat2vec run -c <config>`; because
  of the limitation above, use the Python API instead.
