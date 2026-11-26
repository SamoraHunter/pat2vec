#!/usr/bin/env python3
"""
Automated capabilities index builder for pat2vec.

Scans pat2vec package modules using AST to discover and document all public functions/classes.
Generates machine-readable capabilities.json and human-readable CAPABILITIES.md.
"""

import argparse
import ast
import json
import subprocess
import sys
from functools import lru_cache
from pathlib import Path
from typing import Any

# Fixed paths for this package structure
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
PKG_DIR = REPO_ROOT / "pat2vec"


@lru_cache(maxsize=1)
def load_tag_map() -> dict[str, list[str]]:
    """Load tag rules from YAML file (flat format: name -> [tags]).

    Returns a dict mapping function/class names to their tags.
    Exits with error if duplicate keys are found in YAML.
    """
    import yaml

    tags_file = SCRIPT_DIR.parent / "capabilities_tags.yaml"

    if not tags_file.exists():
        sys.exit(f"Missing {tags_file}")

    data = yaml.safe_load(tags_file.read_text(encoding="utf-8"))

    if not isinstance(data, dict):
        sys.exit("capabilities_tags.yaml must be a mapping of name -> [tags]")

    tag_map: dict[str, list[str]] = {}
    for name, tags in data.items():
        if not isinstance(name, str):
            continue
        if not isinstance(tags, list):
            continue

        # Check for duplicate keys (YAML silently keeps last one)
        if name in tag_map:
            sys.exit(f"Duplicate key in capabilities_tags.yaml: {name}")

        tag_map[name] = sorted(set(t for t in tags if isinstance(t, str)))

    return tag_map


def tags_for(name: str, is_class: bool) -> list[str]:
    """Get tags for a function/class name using flat YAML format."""
    return load_tag_map().get(name, [])


def categorize(name: str, is_class: bool) -> str:
    """Determine category based on function/class prefix."""
    if is_class:
        return "class"

    prefixes = {
        "get_": "get",
        "search_": "search",
        "build_": "build",
        "plot_": "visualize",
        "calculate_": "calculate",
    }

    for prefix, category in prefixes.items():
        if name.startswith(prefix):
            return category

    return "utility"


def extract_signature(node) -> str:
    return f"({ast.unparse(node.args)})"


def scan_package(pkg_dir: Path) -> list[dict[str, Any]]:
    """Scan package directory using AST (no imports required)."""
    entries = []

    try:
        result = subprocess.run(
            [
                "git",
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "--",
                "*.py",
            ],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        py_files = [
            REPO_ROOT / line.strip()
            for line in result.stdout.strip().split("\n")
            if line.strip()
        ]
    except subprocess.CalledProcessError:
        sys.exit("Failed to get git-tracked Python files")

    for path in sorted(py_files):
        try:
            rel = path.relative_to(pkg_dir)
        except ValueError:
            continue

        rel_parts = rel.parts

        # Skip venv, tests, cache, __pycache__, dotfiles (skip directory parts only)
        if any(part.startswith((".", "__")) for part in rel_parts[:-1]):
            continue

        # Skip directories named tests, test, tools and dotted directories (.mypy_cache, etc)
        skip_test_dir = any(p in {"tests", "test", "tools"} for p in rel_parts[:-1])
        if skip_test_dir or path.name.startswith("test_"):
            continue

        # Guard: fail if site-packages found
        if "site-packages" in str(path):
            sys.exit(f"Error: Found site-packages in module path: {path}")

        # Build module path with package prefix
        # Skip __init__.py files
        if path.name == "__init__.py":
            continue
        module_path = "pat2vec." + ".".join(rel_parts[:-1] + (path.stem,))

        try:
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))
        except SyntaxError as e:
            sys.exit(f"Syntax error in {path}: {e}")
        except Exception as e:
            sys.exit(f"Failed to parse {path}: {e}")

        for node in tree.body:
            if not isinstance(
                node,
                (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef),
            ):
                continue

            # Skip private names and protected names
            if node.name.startswith("_"):
                continue

            is_class = isinstance(node, ast.ClassDef)

            # Extract docstring
            doc = ast.get_docstring(node) or ""
            summary = doc.strip().split("\n")[0] if doc else ""

            entry = {
                "name": node.name,
                "module": module_path,
                "kind": "class" if is_class else "function",
                "category": categorize(node.name, is_class),
                "summary": summary,
            }

            # Include tags from YAML mapping
            entry["tags"] = tags_for(node.name, is_class)

            # For functions, include signature
            if not is_class:
                entry["signature"] = extract_signature(node)

            entries.append(entry)

    return entries


def enrich_with_es_info(
    capabilities: list[dict[str, Any]],
    index_configs: dict[str, Any],
) -> list[dict[str, Any]]:
    """Add Elasticsearch index information from existing configs."""
    for entry in capabilities:
        func_name = entry["name"]

        # Try exact match first
        if func_name in index_configs:
            config = index_configs[func_name]
            entry["es_index"] = config.get("index_pattern", "")
            time_field = config.get("time_field")
            if time_field:
                entry["time_field"] = time_field
            continue

        # Try with common suffixes
        for suffix in ["_features", "_annotations"]:
            if func_name.endswith(suffix):
                trial_key = func_name[: -len(suffix)]
                if trial_key in index_configs:
                    config = index_configs[trial_key]
                    entry["es_index"] = config.get("index_pattern", "")
                    time_field = config.get("time_field")
                    if time_field:
                        entry["time_field"] = time_field
                    break

        # Try stripping _features_annotations suffix
        if "es_index" not in entry:
            for suffix in ["_features_annotations"]:
                if func_name.endswith(suffix):
                    trial_key = func_name[: -len(suffix)]
                    if trial_key in index_configs:
                        config = index_configs[trial_key]
                        entry["es_index"] = config.get("index_pattern", "")
                        time_field = config.get("time_field")
                        if time_field:
                            entry["time_field"] = time_field
                        break

    return capabilities


def generate_capabilities_json(
    capabilities: list[dict[str, Any]],
    output_path: Path,
) -> None:
    """Generate capabilities.json file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as f:
        json.dump({"capabilities": capabilities}, f, indent=2)
        f.write("\n")


def generate_compact_md(capabilities: list[dict[str, Any]], output_path: Path) -> None:
    """Generate compact CAPABILITIES.md for agents (one line per function)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# pat2vec Capabilities Index",
        "",
        "Auto-generated from code. Use `pat2vec.capabilities.find('query')` to search.",
        "",
    ]

    # Group by category
    categories: dict[str, list[dict]] = {}
    for cap in capabilities:
        cat = cap.get("category", "other")
        categories.setdefault(cat, []).append(cap)

    for cat in sorted(categories.keys()):
        lines.append(f"## {cat.upper()}")
        lines.append("")

        for cap in sorted(categories[cat], key=lambda x: x["name"]):
            name = cap["name"]
            summary = cap.get("summary", "").replace("\n", " ").strip()[:100]
            idx = cap.get("es_index", "")

            sig = cap.get("signature", "")
            if idx:
                lines.append(
                    f"- `{cap['module']}.{name}{sig}`: {summary} [index: {idx}]",
                )
            else:
                lines.append(f"- `{cap['module']}.{name}{sig}`: {summary}")

        lines.append("")

    with open(output_path, "w") as f:
        f.write("\n".join(lines).strip() + "\n")


def generate_verbose_md(capabilities: list[dict[str, Any]], output_path: Path) -> None:
    """Generate verbose CAPABILITIES_FULL.md for documentation."""
    lines = [
        "# pat2vec Capabilities Documentation",
        "",
        "Auto-generated from code using `scripts/generate_capabilities_index.py`.",
        "",
    ]

    categories: dict[str, list[dict]] = {}
    for cap in capabilities:
        cat = cap.get("category", "other")
        categories.setdefault(cat, []).append(cap)

    for cat in sorted(categories.keys()):
        methods = sorted(categories[cat], key=lambda x: x["name"])
        lines.append(f"## {cat.upper()} Methods")
        lines.append("")

        for method in methods:
            name = method["name"]
            summary = method.get("summary", "No summary available.")
            module = method.get("module", "unknown")
            es_index = method.get("es_index", "N/A")
            time_field = method.get("time_field", "None")

            lines.append(f"### `{name}`")
            lines.append("")
            lines.append(summary)
            lines.append("")
            lines.append(f"- **Module**: `{module}`")
            if "signature" in method:
                lines.append(f"- **Signature**: `{method['signature']}`")
            lines.append(f"- **Elasticsearch Index**: `{es_index}`")
            lines.append(f"- **Time Field**: `{time_field}`")
            lines.append("")

    with open(output_path, "w") as f:
        f.write("\n".join(lines))


def check_consistency(
    capabilities: list[dict[str, Any]],
    index_configs: dict[str, Any],
) -> None:
    """Verify that all get_* functions in index_configs have entries."""
    cap_names = {c["name"] for c in capabilities}

    # Get methods from config that start with get_
    orphaned = [
        name
        for name in sorted(index_configs.keys())
        if name.startswith("get_") and name not in cap_names
    ]

    if orphaned:
        print(
            f"Error: {len(orphaned)} index_configs entries without functions:",
            file=sys.stderr,
        )
        for name in orphaned[:10]:
            print(f"  - {name}", file=sys.stderr)
        if len(orphaned) > 10:
            print(f"  ... and {len(orphaned) - 10} more", file=sys.stderr)
        sys.exit(1)


def load_index_configs_from_ast(config_file: Path) -> dict[str, Any]:
    """Load index configs from elasticsearch_index_config.py using AST parsing."""
    tree = ast.parse(config_file.read_text(encoding="utf-8"))

    # First pass: collect variable definitions (field lists)
    field_vars = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                try:
                    val = ast.literal_eval(node.value)
                    field_vars[target.id] = val
                except Exception:
                    pass

    out = {}
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Subscript)
        ):
            try:
                key_node = node.targets[0].slice
                key = ast.literal_eval(key_node)
                if not isinstance(key, str):
                    continue
                val = node.value
                if (
                    isinstance(val, ast.Call)
                    and getattr(val.func, "id", None) == "IndexConfig"
                ):
                    kw = {}
                    for k in val.keywords:
                        try:
                            # Try to evaluate as literal first
                            v = ast.literal_eval(k.value)
                        except Exception:
                            # If it's a Name node (variable reference), look it up
                            if isinstance(k.value, ast.Name):
                                v = field_vars.get(k.value.id, "")
                            else:
                                v = ""
                        kw[k.arg] = v

                    out[key] = {
                        "index_pattern": kw.get("index_pattern", ""),
                        "time_field": kw.get("time_field"),
                    }
            except Exception:
                pass

    bad = [k for k, v in out.items() if not v.get("index_pattern")]
    if bad:
        sys.exit(f"index_pattern not resolvable for: {bad}")

    if not out:
        sys.exit(f"No IndexConfig entries found in {config_file}")
    return out


def load_index_configs(package_path: Path) -> dict[str, Any]:
    """Load index configurations from elasticsearch_index_config module."""
    config_file = package_path / "util" / "elasticsearch_index_config.py"

    if not config_file.exists():
        print(
            f"Note: Could not find elasticsearch configs at {config_file}",
            file=sys.stderr,
        )
        return {}

    try:
        return load_index_configs_from_ast(config_file)
    except Exception as e:
        sys.exit(f"Failed to parse elasticsearch configs from {config_file}: {e}")


def main() -> None:
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Build pat2vec capabilities index")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Check if generated files match git version",
    )
    args = parser.parse_args()

    print("Building capabilities index...")
    print(f"Package path: {PKG_DIR}")

    # Load index configs (optional - won't break if missing)
    index_configs = load_index_configs(PKG_DIR)
    print(f"Loaded {len(index_configs)} index configurations")

    # Scan package
    capabilities = scan_package(PKG_DIR)
    print(f"Found {len(capabilities)} public symbols")

    # Enrich with ES info
    capabilities = enrich_with_es_info(capabilities, index_configs)

    # Validate: catch stale names in YAML that no longer exist
    names = {c["name"] for c in capabilities}
    yaml_names = set(load_tag_map().keys())
    stale = yaml_names - names
    if stale:
        sys.exit(f"capabilities_tags.yaml lists unknown functions: {sorted(stale)}")

    # Validate: make untagged functions visible
    untagged = [c["name"] for c in capabilities if not c["tags"]]
    missing_summary = [
        c["name"] for c in capabilities if not (c.get("summary") or "").strip()
    ]
    print(f"{len(untagged)} of {len(capabilities)} entries have no tags")
    print(
        f"{len(missing_summary)} of {len(capabilities)} entries have no docstring summary",
    )
    if not any(c["tags"] for c in capabilities):
        sys.exit("No tags were applied at all; check the YAML format")

    # Check consistency
    if index_configs:
        check_consistency(capabilities, index_configs)

    # Generate outputs - write to repo root and docs/
    json_path = PKG_DIR / "capabilities.json"
    md_compact = REPO_ROOT / "CAPABILITIES.md"
    md_verbose = REPO_ROOT / "docs" / "CAPABILITIES_FULL.md"

    generate_capabilities_json(capabilities, json_path)
    generate_compact_md(capabilities, md_compact)
    generate_verbose_md(capabilities, md_verbose)

    print(f"\nGenerated {len(capabilities)} entries:")

    categories: dict[str, int] = {}
    for cap in capabilities:
        cat = cap.get("category", "other")
        categories[cat] = categories.get(cat, 0) + 1

    for cat, count in sorted(categories.items()):
        print(f"  {cat}: {count}")

    print("\nOutput files:")
    print(f"  - {json_path}")
    print(f"  - {md_compact}")
    print(f"  - {md_verbose}")

    if args.check:
        check_git_consistency(REPO_ROOT)


def check_git_consistency(repo_root: Path) -> None:
    """Check if generated files match git version."""
    GENERATED = [
        "pat2vec/capabilities.json",
        "CAPABILITIES.md",
        "docs/CAPABILITIES_FULL.md",
    ]
    try:
        result = subprocess.run(
            ["git", "status", "--porcelain", "--"] + GENERATED,
            cwd=repo_root,
            capture_output=True,
            text=True,
        )
        changed_files = [line for line in result.stdout.strip().split("\n") if line]
        if changed_files:
            print("Uncommitted changes detected:")
            for item in changed_files[:20]:
                print(f"  {item}")
            if len(changed_files) > 20:
                print(f"  ... and {len(changed_files) - 20} more")
            sys.exit(1)
        print("\nGit check complete - no changes detected")
    except FileNotFoundError:
        print("Warning: git not found, skipping consistency check")


if __name__ == "__main__":
    main()
