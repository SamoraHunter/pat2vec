#!/usr/bin/env bash
# =============================================================================
# install_python310.sh - installs Python 3.10 from a tarball (nothing else)
#
# USAGE:
#   1. Put  python-3.10.x-linux-*-x64.tar.gz  in  global_files/
#   2. Put this script in                         global_files/pat2vec/
#   3. Run:   cd global_files/pat2vec && bash install_python310.sh
#
# Result:  global_files/python310/bin/python3.10
# Optional: bash install_python310.sh /path/to/other-python.tar.gz
# Safe to re-run (it replaces any existing python310 folder).
# =============================================================================
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GLOBAL_DIR="$(dirname "$SCRIPT_DIR")"          # global_files/
PY_DIR="$GLOBAL_DIR/python310"
LOG="$SCRIPT_DIR/install_python310.log"

: > "$LOG"
exec > >(tee -a "$LOG") 2>&1

die() { printf '\nERROR: %s\nSee log: %s\n' "$*" "$LOG"; exit 1; }
trap 'die "Failed at line $LINENO: $BASH_COMMAND"' ERR

# ---- find tarball -----------------------------------------------------------
TARBALL="${1:-}"
if [ -z "$TARBALL" ]; then
  for d in "$GLOBAL_DIR" "$SCRIPT_DIR"; do
    cand="$(ls -1 "$d"/python-3.10*.tar.gz 2>/dev/null | sort | tail -n 1 || true)"
    if [ -n "$cand" ]; then TARBALL="$cand"; break; fi
  done
fi
[ -n "$TARBALL" ] && [ -f "$TARBALL" ] || die "No python-3.10*.tar.gz found in $GLOBAL_DIR (or pass the path as an argument)."
echo "Using tarball: $TARBALL"

# ---- extract ----------------------------------------------------------------
echo "Removing any previous install..."
rm -rf "$PY_DIR" "$PY_DIR.tmp"
mkdir -p "$PY_DIR.tmp"

echo "Extracting (can take a minute)..."
tar -xzf "$TARBALL" -C "$PY_DIR.tmp"

PYBIN="$(find "$PY_DIR.tmp" -maxdepth 4 -path '*/bin/python3.10' \( -type f -o -type l \) | sort | head -n 1 || true)"
[ -n "$PYBIN" ] || die "Could not find bin/python3.10 inside the tarball."
mv "$(dirname "$(dirname "$PYBIN")")" "$PY_DIR"
rm -rf "$PY_DIR.tmp"

# ---- verify -----------------------------------------------------------------
export LD_LIBRARY_PATH="$PY_DIR/lib:${LD_LIBRARY_PATH:-}"
"$PY_DIR/bin/python3.10" --version || die "Python extracted but will not start (missing system libraries?)."

# ---- put python3.10 on the PATH (needs root) --------------------------------
if [ "$(id -u)" = "0" ]; then
  chown -R "$(stat -c '%u:%g' "$GLOBAL_DIR")" "$PY_DIR" 2>/dev/null || true

  echo "Registering python3.10 system-wide..."
  echo "$PY_DIR/lib" > /etc/ld.so.conf.d/python310.conf
  ldconfig
  ln -sf "$PY_DIR/bin/python3.10" /usr/local/bin/python3.10

  # prove it works WITHOUT any LD_LIBRARY_PATH help
  env -u LD_LIBRARY_PATH /usr/local/bin/python3.10 --version \
    || die "python3.10 symlink created but will not start."

  cat <<MSG

=====================================================================
  DONE. Python 3.10 installed at: $PY_DIR
  'python3.10' is now on the PATH (/usr/local/bin/python3.10).
  Other installers (e.g. install_pat2vec.sh) will find it automatically.

  NOTE: if the container is recreated, just run this script again.
=====================================================================
MSG
else
  cat <<MSG

=====================================================================
  DONE. Python 3.10 installed at: $PY_DIR

  You are not root, so it was NOT added to the PATH. To use it, run:
    export LD_LIBRARY_PATH="$PY_DIR/lib:\${LD_LIBRARY_PATH:-}"
    export PATH="$PY_DIR/bin:\$PATH"
  (or re-run this script with sudo / as root)
=====================================================================
MSG
fi
