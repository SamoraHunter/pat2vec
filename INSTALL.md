# Installation Guide

## Quick Start (for most users)

### Option 1: PyPI Installation (Recommended)

```bash
pip install pat2vec[all]
```

This is the simplest way to get started with pat2vec.

### Option 2: Source Installation (For development/contributors)

If you need the full codebase or want to contribute:

```bash
git clone https://github.com/SamoraHunter/pat2vec.git
cd pat2vec
chmod +x install_pat2vec.sh
```

Choose one of the following installation methods.

### Installation A: Without a Proxy

If you have direct internet access and do not need a corporate proxy or private PyPI mirror, simply run:

```bash
./install_pat2vec.sh
```

No `env` file or additional environment configuration is required.

### Installation B: With a Proxy

If your network requires a corporate proxy or private PyPI mirror, configure and load the environment variables before running the installer.

**Step 1: Create an `env` file**

Create a file named `env` (without a leading dot) in the same directory as `install_pat2vec.sh`.

Example contents:

```bash
# Internal proxy configuration
INTERNAL_PROXY_HOST=proxy.company.com:8080

# PyPI mirror configuration
PYPI_MIRROR_URL=https://pypi.company.com/simple
INTERNAL_PYPI_MIRROR=https://pypi.company.com/simple

# HTTP/HTTPS proxy
HTTP_PROXY=http://proxy.company.com:8080
HTTPS_PROXY=http://proxy.company.com:8080

# Python interpreter (if required)
PYTHON_ENV=/usr/local/python310/bin/python3.10
```

Replace the example values with your organisation's actual configuration.

**Step 2: Load the environment variables**

Run the following commands in your terminal from the project directory:

```bash
set -a
source ./env
set +a
```

These commands:

- `set -a`: Automatically exports all subsequently defined variables.
- `source ./env`: Loads the variables from the `env` file into your current terminal session.
- `set +a`: Disables automatic exporting after the file has been loaded.

The exported variables are now available to the installer and its child processes.

**Important:**
- The file must be named `env`, without a leading dot.
- Do not execute it using `./env`; use `source ./env`.
- No `export` keywords are needed inside the file.
- The environment variables remain available in the current terminal session.
- If you open a new terminal, you must load the file again.
- Do not commit the `env` file if it contains internal infrastructure details or credentials.

**Step 3: Run the installer with proxy support**

Once the environment variables have been loaded, run:

```bash
./install_pat2vec.sh --proxy
```

The installer inherits the exported proxy and PyPI configuration from your terminal session.

## Directory Structure

After running `install_pat2vec.sh`, your project directory should look like:

```text
your_project_folder/
├── credentials.py              # ← Edit with your Elasticsearch credentials
├── medcat_models/              # ← Add your MedCAT model pack(s)
│   └── your_model.zip
└── pat2vec/                    # ← This repository
    ├── notebooks/
    │   └── example_usage.ipynb
    └── ...
```

## Post-Installation Setup

For production use (real clinical data), configure your environment.

### Configure Elasticsearch Credentials

1. **Edit `credentials.py`** with your Elasticsearch details (the template is created automatically by `install_pat2vec.sh`):

```python
# Do NOT commit this file to version control!

# Elasticsearch cluster hosts - list of URLs
hosts = [
    "https://localhost:8000"
]

# Authentication - choose ONE method:

# Method 1: API Key (uncomment and set)
# api_key = "your_api_key"

# Method 2: Basic Auth (username/password) - uncomment and fill in
username = "your_username"
password = "your_password"
```

### Add MedCAT Model (Optional)

Store pre-trained MedCAT models in `medcat_models/`:

```bash
# Download model from official sources (e.g., UK NHS models)
cp downloaded_model.zip medcat_models/
```

## Installation Options Reference

| Flag | Description |
|------|-------------|
| `--proxy` | Enable proxy support (requires `INTERNAL_PROXY_HOST` and `PYPI_MIRROR_URL`) |
| `--dev` | Install development dependencies (pytest, sphinx, etc.) |
| `--all` | Install all optional feature modules (medcat, advanced analytics) |
| `--force` / `--rebuild` | Remove existing venv and reinstall |
| `--name <name>` | Custom virtual environment name |
| `--global-files-dir <path>` | Override global files directory location |
| `--python <path>` | Specify exact Python interpreter path |
| `--no-clone` | Skip cloning of helper repositories |

## Verification

After installation, verify your setup:

```bash
# Activate the virtual environment
source pat2vec_env/bin/activate

# Test import
python -c "import pat2vec; print(pat2vec.__version__)"

# Run health check
python -c "from pat2vec import check_system; check_system()"
```

## Next Steps

1. **Configure credentials**: Edit `credentials.py` with your Elasticsearch connection details.
2. **Add MedCAT model** (if using NLP): Place your model pack in `medcat_models/`.
3. **Run the notebook**: See [README.md](README.md) for usage examples.

## Need Help?

See the full documentation at: https://samorahunter.github.io/pat2vec/
