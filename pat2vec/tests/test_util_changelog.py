"""Tests for changelog generation utility."""

import subprocess

import pytest


def test_generate_changelog_unreleased_section():
    """Test that changelog includes unreleased commits section."""
    from pat2vec.util.generate_changelog import generate_changelog

    changelog = generate_changelog(None)

    assert "Unreleased" in changelog
    assert "Total commits:" in changelog


def test_generate_changelog_categories():
    """Test that changelog properly categorizes different commit types."""
    from pat2vec.util.generate_changelog import generate_changelog

    changelog = generate_changelog(None)

    required_categories = ["Features", "Bug Fixes", "Tests", "Refactoring"]

    for category in required_categories:
        assert f"### {category}" in changelog, f"Missing category: {category}"


def test_generate_changelog_file_output(tmp_path):
    """Test that changelog can be written to a file."""
    from pat2vec.util.generate_changelog import generate_changelog

    output_file = tmp_path / "test_changelog.md"

    result = generate_changelog(str(output_file))

    assert result == ""
    assert output_file.exists()
    content = output_file.read_text()
    assert "Unreleased" in content


def test_parse_conventional_commit():
    """Test parsing of conventional commit messages."""
    from pat2vec.util.generate_changelog import parse_conventional_commit

    test_cases = [
        {
            "input": "feat(config): add new config options",
            "expected": {
                "type": "feat",
                "scope": "config",
                "description": "add new config options",
            },
        },
        {
            "input": "fix(annotation): handle empty results",
            "expected": {
                "type": "fix",
                "scope": "annotation",
                "description": "handle empty results",
            },
        },
        {
            "input": "docs: update README",
            "expected": {"type": "docs", "scope": None, "description": "update README"},
        },
    ]

    for test_case in test_cases:
        result = parse_conventional_commit(test_case["input"])
        assert result is not None
        assert result["type"] == test_case["expected"]["type"]
        assert result["scope"] == test_case["expected"]["scope"]
        assert result["description"] == test_case["expected"]["description"]


def test_parse_conventional_commit_breaking():
    """Test breaking change detection."""
    from pat2vec.util.generate_changelog import parse_conventional_commit

    result = parse_conventional_commit("feat!: breaking API change")
    assert result is not None
    assert result["breaking"] is True

    result = parse_conventional_commit("fix: regular fix (no breaking)")
    assert result is not None
    assert result["breaking"] is False


def test_categorize_commit_features():
    """Test commit categorization for features."""
    from pat2vec.util.generate_changelog import categorize_commit

    commit = {"subject": "feat(annotation): addnew API endpoints"}
    result = categorize_commit(commit)

    assert result is not None
    category, message, breaking = result
    assert category[0] == "Features"
    assert "annotation" in message


def test_categorize_commit_bugfix():
    """Test commit categorization for bug fixes."""
    from pat2vec.util.generate_changelog import categorize_commit

    commit = {"subject": "fix(config): correct default values"}
    result = categorize_commit(commit)

    assert result is not None
    category, message, breaking = result
    assert category[0] == "Bug Fixes"


def test_get_commits_unreleased():
    """Test that we can retrieve unreleased commits."""
    from pat2vec.util.generate_changelog import get_commits_unreleased

    commits = get_commits_unreleased()

    assert isinstance(commits, list)
    assert len(commits) > 0


def test_run_changelog_cli_command():
    """Test the CLI changelog command works."""
    result = subprocess.run(
        ["python", "-m", "pat2vec.cli", "changelog"],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0
    assert "Unreleased" in result.stdout


def test_changelog_markdown_formatting():
    """Test that changelog has proper markdown formatting."""
    from pat2vec.util.generate_changelog import generate_changelog

    changelog = generate_changelog(None)

    lines = changelog.split("\n")

    assert "# Changelog" in changelog
    assert lines[0].startswith("# "), "First line should be h1 heading"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
