#!/bin/bash

VENV_NAME="pat2vec_env"
VENV_DIR="$(pwd)/$VENV_NAME"
PROXY_MODE=false
CLONE_REPOS=true
FORCE_CLEAN=false
INSTALL_MODE="lite"
DEV_MODE=false
PYTHON_OVERRIDE=""
SCRIPT_DIR="$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
GLOBAL_FILES_DIR="$(dirname "$SCRIPT_DIR")"
CUSTOM_GLOBAL_FILES_DIR=""
PYPI_MIRROR_URL="${PYPI_MIRROR_URL:-}"

show_help() {
    echo "Usage: ./install_pat2vec.sh [OPTIONS]"
    echo ""
    echo "Options:"
    echo "  -h, --help                    Show this help message"
    echo "  -p, --proxy                   Install with proxy support (requires INTERNAL_PROXY_HOST and PYPI_MIRROR_URL)"
    echo "  --no-clone                    Skip git clone operations (snomed_methods repository)"
    echo "  -f, --force                   Remove existing files and perform fresh install"
    echo "  --rebuild                     Rebuild virtual environment even if it exists (requires different Python version)"
    echo "  -a, --all                     Install all components (overrides default lite installation)"
    echo "  --dev                         Install development dependencies (pytest, sphinx, etc.)"
    echo "  --name <name>                 Name for the virtual environment (default: pat2vec_env)"
    echo "  --global-files-dir <path>     Override the global files directory (default: parent of pat2vec repo)"
    echo "  --python <path>               Explicit path to Python interpreter to use"
    echo ""
    echo "Environment Variables:"
    echo "  PYTHON_ENV                    Explicit path to Python interpreter (takes precedence over --name, overridden by --python)"
    echo "  PYPI_MIRROR_URL               PyPI mirror URL for private repositories"
    echo "  INTERNAL_PROXY_HOST           Proxy host for corporate networks (with -p/--proxy flag)"
    echo "  INTERNAL_PYPI_MIRROR          Internal PyPI mirror URL (for proxy mode)"
    echo ""
    echo "Quick Start Examples:"
    echo "  Basic install:              bash install_pat2vec.sh"
    echo "  With proxy support:         export PYPI_MIRROR_URL=https://pypi.company.com/simple && bash install_pat2vec.sh --proxy"
    echo "  With env file:              Create env (or legacy .env) with PYPI_MIRROR_URL and run: bash install_pat2vec.sh"
    echo "  Development setup:          bash install_pat2vec.sh --dev"
    echo "  Full installation:          bash install_pat2vec.sh --all"
    echo ""
    echo "For more details, see INSTALL.md in the pat2vec repository."
}

setup_medcat_models() {
    echo "Checking if medcat_models directory exists inside global_files..."

    # Check if the directory already exists
    if [ ! -d "$GLOBAL_FILES_DIR/medcat_models" ]; then
        echo "Directory medcat_models does not exist, creating it..."
        mkdir -p "$GLOBAL_FILES_DIR/medcat_models" || { echo "Failed to create medcat_models directory"; return 1; }
    else
        echo "medcat_models directory already exists, skipping creation."
    fi

    # Create the placeholder file or skip if it's already there
    echo "Place your MedCAT model pack in this directory" > "$GLOBAL_FILES_DIR/medcat_models/put_medcat_modelpack_here.txt"
}


copy_credentials() {
    echo "Starting credentials setup process..."
    echo "Target directory: $GLOBAL_FILES_DIR"

    # Source template from config/credentials_template.py in the pat2vec repo
    local source_file="$SCRIPT_DIR/config/credentials_template.py"
    local target_file="$GLOBAL_FILES_DIR/credentials.py"

    echo "Looking for credentials template at: $source_file"

    # Check if source file exists
    if [ ! -f "$source_file" ]; then
        echo "WARNING: Source credentials template not found at: $source_file"
        echo "Skipping credentials copy — create $target_file manually from the template."
        return 0
    fi

    echo "Source template found at: $source_file"

    # Check if target file already exists
    if [ -f "$target_file" ]; then
        echo "Target credentials file already exists at: $target_file"
        if [ "$FORCE_CLEAN" = true ]; then
            echo "Force clean enabled, removing existing credentials file..."
            rm "$target_file" || { echo "ERROR: Failed to remove existing credentials file"; return 1; }
        else
            echo "Skipping credentials copy (use -f to force overwrite)"
            return 0
        fi
    fi

    # Attempt to copy the template file
    echo "Copying credentials template..."
    cp "$source_file" "$target_file"

    if [ $? -eq 0 ]; then
        echo "Credentials template copied successfully to: $target_file"
        echo ""
        echo "IMPORTANT: Please edit $target_file and populate it with your actual Elasticsearch credentials!"
        ls -l "$target_file"  # Verify the file exists and show its details
    else
        echo "ERROR: Failed to copy credentials template file"
        return 1
    fi
}

clone_repositories() {
    # Save current directory
    local current_dir=$(pwd)

    # Change to global_files directory
    cd "$GLOBAL_FILES_DIR" || { echo "Error: Could not change to global_files directory"; return 1; }

    local snomed_repo_url="https://github.com/SamoraHunter/snomed_methods.git"

    local repos=(
        "$snomed_repo_url"
    )

    # Save current proxy settings
    local saved_http_proxy="$http_proxy"
    local saved_https_proxy="$https_proxy"
    local saved_git_http_proxy=""
    local saved_git_https_proxy=""

    # Get current git proxy settings if they exist
    saved_git_http_proxy=$(git config --global --get http.proxy 2>/dev/null || echo "")
    saved_git_https_proxy=$(git config --global --get https.proxy 2>/dev/null || echo "")

    # Only disable the proxy if we are NOT in proxy mode.
    if [ "$PROXY_MODE" = false ]; then
        echo "Temporarily disabling proxy for Git operations..."

        # Unset environment proxy variables for git operations
        unset http_proxy
        unset https_proxy
        unset HTTP_PROXY
        unset HTTPS_PROXY

        # Unset git proxy configuration temporarily
        git config --global --unset http.proxy 2>/dev/null || true
        git config --global --unset https.proxy 2>/dev/null || true
    fi

    for repo in "${repos[@]}"; do
        local repo_name=$(basename "$repo" .git)
        if [ ! -d "$repo_name" ]; then
            echo "Cloning $repo..."
            if ! git clone "$repo"; then
                echo "WARNING: Failed to clone $repo_name. This might be due to a permission issue or network problem. Continuing installation..."
            else
                echo "Successfully cloned $repo_name."
            fi
        else
            echo "$repo_name already exists, skipping..."
        fi
    done

    # Restore proxy settings
    if [ "$PROXY_MODE" = false ]; then
        echo "Restoring proxy settings..."
        if [ -n "$saved_http_proxy" ]; then
            export http_proxy="$saved_http_proxy"
        fi
        if [ -n "$saved_https_proxy" ]; then
            export https_proxy="$saved_https_proxy"
        fi
        if [ -n "$saved_git_http_proxy" ]; then
            git config --global http.proxy "$saved_git_http_proxy"
        fi
        if [ -n "$saved_git_https_proxy" ]; then
            git config --global https.proxy "$saved_git_https_proxy"
        fi
    fi

    # Return to original directory
    cd "$current_dir" || { echo "Error: Could not return to original directory"; return 1; }
}

main() {

(
    # Run in a subshell with -e to exit immediately on error without killing the parent shell.
    #
    # Environment files are loaded FIRST (before argument parsing), in this order:
    #   1. ./.env  - legacy name, still supported
    #   2. ./env   - current name (documented in INSTALL.md; see env.example)
    # Later files override variables from earlier ones.
    #
    # Loading uses:
    #   set -a    : Enables "automatic export" of all variables defined in sourced files
    #   source    : Loads environment variables from the file
    #   set +a    : Disables automatic export after sourcing
    #
    # This allows users to define variables WITHOUT using the 'export' keyword.
    # Example env file content:
    #   PYPI_MIRROR_URL=https://pypi.company.com/simple  (no 'export' needed!)
    #   INTERNAL_PROXY_HOST=proxy.company.com:8080
    #
    for env_file in "./.env" "./env"; do
        if [ -f "$env_file" ]; then
            set -a  # Enable automatic export of new variables defined in sourced file
            source "$env_file" 2>/dev/null || true
            set +a  # Disable automatic export after sourcing is complete
        fi
    done

    # Now process command line arguments (.Proxy mode requires env vars to be already loaded)

    set -e  # Exit immediately on error

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -p|--proxy) PROXY_MODE=true; shift;;
        --no-clone) CLONE_REPOS=false; shift;;
        -f|--force) FORCE_CLEAN=true; shift;;
        --rebuild) FORCE_CLEAN=true; shift;;
        -a|--all) INSTALL_MODE="all"; shift;;
        --dev) DEV_MODE=true; shift;;
        --name)
            if [ -z "$2" ] || [[ "$2" == -* ]]; then
                echo "ERROR: --name requires a name argument." >&2
                exit 1
            fi
            VENV_NAME="$2"
            VENV_DIR="$(pwd)/$VENV_NAME"
            shift 2;;
        --global-files-dir)
            if [ -z "$2" ] || [[ "$2" == -* ]]; then
                echo "ERROR: --global-files-dir requires a path argument." >&2
                exit 1
            fi
            CUSTOM_GLOBAL_FILES_DIR="$2"
            shift 2;;
        --python)
            if [ -z "$2" ] || [[ "$2" == -* ]]; then
                echo "ERROR: --python requires a path argument." >&2
                exit 1
            fi
            PYTHON_OVERRIDE="$2"
            shift 2;;
        -h|--help) show_help; return 0;;
        *) echo "Unknown option: $1"; show_help; exit 1;;
    esac
done

# Check for PYTHON_ENV environment variable if --python not specified
if [ -z "$PYTHON_OVERRIDE" ] && [ -n "$PYTHON_ENV" ]; then
    PYTHON_OVERRIDE="$PYTHON_ENV"
fi

# Apply custom global files dir if provided, otherwise use the default
if [ -n "$CUSTOM_GLOBAL_FILES_DIR" ]; then
    GLOBAL_FILES_DIR="$(realpath -m "$CUSTOM_GLOBAL_FILES_DIR")"
    echo "Using custom global files directory: $GLOBAL_FILES_DIR"
    # Create it if it doesn't exist yet
    mkdir -p "$GLOBAL_FILES_DIR" || { echo "ERROR: Could not create directory: $GLOBAL_FILES_DIR" >&2; exit 1; }
fi


# Handle PyPI mirror configuration (backward compatible with --proxy mode)
PIP_INDEX_ARGS=()

# Check for old proxy mode variables (INTERNAL_PROXY_HOST, INTERNAL_PYPI_MIRROR)
if [ "$PROXY_MODE" = true ]; then
    if [ -z "$INTERNAL_PROXY_HOST" ] || [ -z "$INTERNAL_PYPI_MIRROR" ]; then
        echo "ERROR: Proxy mode (-p/--proxy) requires INTERNAL_PROXY_HOST and INTERNAL_PYPI_MIRROR environment variables to be set." >&2
        exit 1
    fi
    echo "Using proxy/mirror mode with INTERNAL_PYPI_MIRROR"
    PIP_INDEX_ARGS=("--trusted-host" "$INTERNAL_PROXY_HOST" "-i" "$INTERNAL_PYPI_MIRROR")
else
    # Check for new PYPI_MIRROR_URL environment variable (non-proxy mode)
    if [ -n "$PYPI_MIRROR_URL" ]; then
        echo "Using PyPI mirror: $PYPI_MIRROR_URL"
        PIP_INDEX_ARGS=("-i" "$PYPI_MIRROR_URL" "--trusted-host" "$(echo "$PYPI_MIRROR_URL" | sed -E 's|^https?://||' | cut -d'/' -f1)")
    fi
fi


# Verify we're in the pat2vec directory
if [[ ! "$(basename "$(pwd)")" == "pat2vec" ]]; then
    echo "Error: This script must be run from the pat2vec directory"
    exit 1
fi

# Pre-flight check for write permissions in the global files directory
if [ ! -w "$GLOBAL_FILES_DIR" ]; then
    echo "ERROR: No write permission in the target directory: '$GLOBAL_FILES_DIR'." >&2
    echo "Tip: In a dev container, use --global-files-dir to pick a writable location, e.g.:" >&2
    echo "     bash install_pat2vec.sh --dev --global-files-dir \"\$HOME/.pat2vec_global\"" >&2
    exit 1
fi

# Clone additional repositories if needed
if [ "$CLONE_REPOS" = true ]; then
    clone_repositories
fi

# Setup MedCAT models directory in global_files
setup_medcat_models

# Copy the credentials if needed
copy_credentials

if [ "$FORCE_CLEAN" = true ] && [ -d "$VENV_DIR" ]; then
    echo "Force clean enabled, removing existing virtual environment at $VENV_DIR..."
    rm -rf "$VENV_DIR"
fi

PYTHON_CMD=""

validate_python_version() {
    local python_path="$1"
    if ! "$python_path" --version >/dev/null 2>&1; then
        echo "ERROR: Cannot execute Python interpreter: $python_path" >&2
        return 1
    fi

    local version_str=$("$python_path" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
    IFS='.' read -r major minor <<< "$version_str"

    if [ "$major" -lt 3 ] || ([ "$major" -eq 3 ] && [ "$minor" -lt 10 ]); then
        echo "ERROR: Python $version_str is not supported. Minimum required version is Python 3.10." >&2
        return 1
    fi

    if [ "$major" -gt 3 ] || ([ "$major" -eq 3 ] && [ "$minor" -ge 15 ]); then
        echo "WARNING: Python $version_str may not be fully tested. Supported versions: Python 3.10 - 3.14." >&2
    fi

    return 0
}

check_existing_venv() {
    local venv_path="$1"
    if [ ! -d "$venv_path" ]; then
        return 1
    fi

    local existing_python=""
    if [ -x "$venv_path/bin/python" ]; then
        existing_python="$venv_path/bin/python"
    elif [ -x "$venv_path/bin/python3" ]; then
        existing_python="$venv_path/bin/python3"
    else
        return 1
    fi

    local current_version=$("$existing_python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
    echo "$current_version"
    return 0
}

if [ -n "$PYTHON_OVERRIDE" ]; then
    local_found=false

    if [ -f "$PYTHON_OVERRIDE" ] && [ -x "$PYTHON_OVERRIDE" ]; then
        PYTHON_CMD="$PYTHON_OVERRIDE"
        local_found=true
    elif command -v "$PYTHON_OVERRIDE" >/dev/null; then
        PYTHON_CMD=$(command -v "$PYTHON_OVERRIDE")
        local_found=true
    fi

    if [ "$local_found" = false ]; then
        echo "ERROR: Python interpreter not found or not executable: $PYTHON_OVERRIDE" >&2
        exit 1
    fi

    if ! validate_python_version "$PYTHON_CMD"; then
        exit 1
    fi
    echo "Using explicit Python interpreter from override: $PYTHON_OVERRIDE ($("$PYTHON_OVERRIDE" --version 2>&1))"
elif [ -n "$PYTHON_ENV" ]; then
    local_found=false

    if [ -f "$PYTHON_ENV" ] && [ -x "$PYTHON_ENV" ]; then
        PYTHON_CMD="$PYTHON_ENV"
        local_found=true
    elif command -v "$PYTHON_ENV" >/dev/null; then
        PYTHON_CMD=$(command -v "$PYTHON_ENV")
        local_found=true
    fi

    if [ "$local_found" = false ]; then
        echo "ERROR: Python interpreter from PYTHON_ENV not found or not executable: $PYTHON_ENV" >&2
        exit 1
    fi

    if ! validate_python_version "$PYTHON_CMD"; then
        exit 1
    fi
    echo "Using explicit Python interpreter from PYTHON_ENV: $PYTHON_ENV ($("$PYTHON_CMD" --version 2>&1))"
else
    echo "Detecting Python interpreter..."

    detected=false

    # Check for supported Python versions in order of preference (3.10 first)
    if command -v python3.10 >/dev/null; then
        PYTHON_CMD="python3.10"
        echo "Found Python 3.10, using interpreter: python3.10"
        detected=true
    elif command -v python3.11 >/dev/null; then
        PYTHON_CMD="python3.11"
        echo "Found Python 3.11, using interpreter: python3.11"
        detected=true
    elif command -v python3.12 >/dev/null; then
        PYTHON_CMD="python3.12"
        echo "Found Python 3.12, using interpreter: python3.12"
        detected=true
    elif command -v python3.13 >/dev/null; then
        PYTHON_CMD="python3.13"
        echo "Found Python 3.13, using interpreter: python3.13"
        detected=true
    elif command -v python3.14 >/dev/null; then
        PYTHON_CMD="python3.14"
        echo "Found Python 3.14, using interpreter: python3.14"
        detected=true
    fi

    if [ "$detected" = false ]; then
        if command -v python3 >/dev/null; then
            PYTHON_CMD="python3"
            echo "No specific Python version found, using general python3 ($($PYTHON_CMD --version 2>&1))"
        elif command -v python >/dev/null; then
            PYTHON_CMD="python"
            echo "No specific Python version found, using general python ($($PYTHON_CMD --version 2>&1))"
        else
            echo "ERROR: Python is not installed." >&2
            exit 1
        fi
    fi

    if ! validate_python_version "$PYTHON_CMD"; then
        exit 1
    fi
fi

echo "Selected Python interpreter: $PYTHON_CMD ($($PYTHON_CMD --version 2>&1))"

existing_version=""
if [ -d "$VENV_DIR" ]; then
    existing_version=$(check_existing_venv "$VENV_DIR")
fi

if [ -n "$existing_version" ]; then
    current_python_version=$("$PYTHON_CMD" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')

    if [ "$existing_version" != "$current_python_version" ]; then
        echo "WARNING: Existing virtual environment uses Python $existing_version but selected interpreter is Python $current_python_version."
        if [ "$FORCE_CLEAN" = true ]; then
            echo "Rebuild enabled, removing existing virtual environment at $VENV_DIR..."
            rm -rf "$VENV_DIR"
        else
            echo ""
            echo "To rebuild with a different Python version, use:"
            echo "  ./install_pat2vec.sh --rebuild [--name <env_name>]"
            echo ""
            echo "Or set the PYTHON_ENV environment variable or use --python option."
            echo "Aborting to preserve existing environment and packages."
            exit 1
        fi
    else
        echo "Existing virtual environment found with matching Python version ($existing_version)."
        if [ "$FORCE_CLEAN" = true ]; then
            echo "Force clean enabled, removing existing virtual environment at $VENV_DIR..."
            rm -rf "$VENV_DIR"
        else
            echo "Skipping venv creation (use --rebuild or --force to rebuild)"
        fi
    fi
fi

echo "Creating virtual environment..."

if [ ! -d "$VENV_DIR" ]; then
    if ! $PYTHON_CMD -m venv "$VENV_DIR"; then
        echo "ERROR: Failed to create virtual environment using $PYTHON_CMD" >&2
        exit 1
    fi

    echo "Virtual environment created successfully at $VENV_DIR"

    verify_python_version=$("$VENV_DIR/bin/python" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
    echo "Verified virtual environment Python version: $verify_python_version"
else
    echo "Virtual environment already exists at $VENV_DIR"
fi

echo "Activating virtual environment..."
if [ ! -f "$VENV_DIR/bin/activate" ]; then
    echo "ERROR: Virtual environment activation script not found at $VENV_DIR/bin/activate"
    exit 1
fi
source "$VENV_DIR/bin/activate" || { echo "ERROR: Failed to activate virtual environment"; return 1; }

# Prevent user-level pip installs inside the virtual environment
unset PIP_USER

echo "Upgrading pip..."
pip_upgrade_args=("--upgrade" "pip")
if [ -n "${PIP_INDEX_ARGS:-}" ]; then
    pip_upgrade_args+=("${PIP_INDEX_ARGS[@]}")
fi
$PYTHON_CMD -m pip install "${pip_upgrade_args[@]}"

echo "Installing project dependencies..."

extras=""
if [ "$INSTALL_MODE" = "all" ]; then
    extras="all"
fi
if [ "$DEV_MODE" = true ]; then
    [ -n "$extras" ] && extras+=","
    extras+="dev"
fi

INSTALL_TARGET="."
[ -n "$extras" ] && INSTALL_TARGET=".[$extras]"

echo "Running pip install -e \"$INSTALL_TARGET\""
pip_install_args=("-e" "$INSTALL_TARGET")
if [ -n "${PIP_INDEX_ARGS:-}" ]; then
    pip_install_args+=("${PIP_INDEX_ARGS[@]}" "--retries" "5" "--timeout" "60")
fi

$VENV_DIR/bin/pip install "${pip_install_args[@]}"

echo "Installing SpaCy model..."
SPACY_MODEL_URL="https://github.com/explosion/spacy-models/releases/download/en_core_web_md-3.7.1/en_core_web_md-3.7.1-py3-none-any.whl"
pip_spacy_args=()
if [ -n "${PIP_INDEX_ARGS:-}" ]; then
    pip_spacy_args+=("en-core-web-md==3.7.1")
    pip_spacy_args+=("${PIP_INDEX_ARGS[@]}")
else
    pip_spacy_args+=("$SPACY_MODEL_URL")
fi

$VENV_DIR/bin/pip install "${pip_spacy_args[@]}"

echo "Adding virtual environment to Jupyter kernelspec..."
$VENV_DIR/bin/python -m ipykernel install --user --name="$VENV_NAME"

echo "Deactivating virtual environment..."
deactivate

# ============================================================================
# INSTALLATION SUMMARY REPORT
# ============================================================================
echo ""
echo "============================================================"
echo "          INSTALLATION SUMMARY REPORT"
echo "============================================================"
echo ""
echo "✓ Virtual Environment:"
echo "    Location: $VENV_DIR"
if [ -f "$VENV_DIR/bin/python" ]; then
    echo "    Python: $($VENV_DIR/bin/python --version 2>&1)"
else
    echo "    Python: Not found"
fi
echo ""
echo "✓ Selected Host Python:"
echo "    Command: $PYTHON_CMD"
echo "    Version: $($PYTHON_CMD --version 2>&1)"
echo ""
echo "✓ System Python Interpreters Available:"
for py in python3.10 python3.11 python3.12 python3.13 python3.14; do
    if command -v "$py" >/dev/null 2>&1; then
        echo "    ✓ $py: $($py --version 2>&1)"
    else
        echo "    ✗ $py: not installed"
    fi
done
echo ""
echo "✓ Key Dependencies (in venv):"
if [ -f "$VENV_DIR/bin/pip" ]; then
    echo "    eland: $($VENV_DIR/bin/pip show eland 2>/dev/null | grep -E '^Version:' || echo 'not installed')"
    echo "    elasticsearch: $($VENV_DIR/bin/pip show elasticsearch 2>/dev/null | grep -E '^Version:' || echo 'not installed')"
    echo "    medcat: $($VENV_DIR/bin/pip show medcat 2>/dev/null | grep -E '^Version:' || echo 'not installed')"
fi
echo ""
echo "✓ Project Directories:"
if [ -d "$GLOBAL_FILES_DIR" ]; then
    echo "    Global files: $GLOBAL_FILES_DIR"
    if [ -d "$GLOBAL_FILES_DIR/medcat_models" ]; then
        echo "    ✓ medcat_models/: exists"
    else
        echo "    ✗ medcat_models/: missing (run setup_medcat_models())"
    fi
else
    echo "    Global files: not found"
fi
echo ""
if [ -f "$GLOBAL_FILES_DIR/credentials.py" ]; then
    echo "    ✓ credentials.py: configured"
else
    echo "    ✗ credentials.py: missing (copy from $SCRIPT_DIR/pat2vec/util/credentials.py)"
fi
echo ""
echo "✓ To activate the environment:"
echo "    source $VENV_DIR/bin/activate"
echo ""
echo "============================================================"

)
local status=$?
return $status

}

# Pass all script arguments to the main function
main "$@"
