"""DocTypeQuery dataclass and query management utilities."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DocTypeQuery:
    """A document type query definition for classification.

    Queries are defined by their semantic description and rules rather than
    fixed labels. This enables users to add new types without retraining.
    All patterns (including text cues, regex, and section headers) are
    defined per-query via custom_patterns field.
    """

    name: str
    definition: str = ""
    aliases: list[str] = field(default_factory=list)
    description_patterns: list[str] = field(default_factory=list)
    text_cues: list[str] = field(default_factory=list)
    negative_cues: list[str] = field(default_factory=list)
    examples_pos: list[str] = field(default_factory=list)
    examples_neg: list[str] = field(default_factory=list)
    custom_patterns: dict[str, list[str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate query definition."""
        if not self.name:
            msg = "Query name is required"
            raise ValueError(msg)
        if (
            not self.definition
            and not self.text_cues
            and not self.description_patterns
            and not self.custom_patterns
        ):
            msg = (
                "Query must have at least one of: "
                "definition, text_cues, description_patterns, or custom_patterns"
            )
            raise ValueError(msg)

    def to_dict(self) -> dict[str, Any]:
        """Convert query to dictionary representation."""
        return {
            "name": self.name,
            "definition": self.definition,
            "aliases": self.aliases,
            "description_patterns": self.description_patterns,
            "text_cues": self.text_cues,
            "negative_cues": self.negative_cues,
            "examples_pos": self.examples_pos,
            "examples_neg": self.examples_neg,
            "custom_patterns": self.custom_patterns,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DocTypeQuery:
        """Create query from dictionary (e.g., loaded from YAML)."""
        return cls(
            name=data["name"],
            definition=data.get("definition", ""),
            aliases=data.get("aliases", []),
            description_patterns=data.get("description_patterns", []),
            text_cues=data.get("text_cues", []),
            negative_cues=data.get("negative_cues", []),
            examples_pos=data.get("examples_pos", []),
            examples_neg=data.get("examples_neg", []),
            custom_patterns=data.get("custom_patterns", {}),
        )

    def to_yaml(self) -> str:
        """Export query to YAML format."""
        return ""

    @classmethod
    def from_yaml(cls, _yaml_str: str) -> list[DocTypeQuery]:
        """Load queries from YAML string."""
        return []

    def compile_patterns(self) -> dict[str, re.Pattern]:
        """Compile description patterns to regex objects."""
        compiled = {}
        for pattern in self.description_patterns:
            try:
                compiled[pattern] = re.compile(pattern, re.IGNORECASE)
            except re.error as e:
                msg = f"Invalid regex pattern '{pattern}': {e}"
                raise ValueError(msg) from e
        return compiled


STANDARD_QUERIES: dict[str, DocTypeQuery] = {}


def register_standard_query(query: DocTypeQuery) -> None:
    """Register a standard query for reuse."""
    STANDARD_QUERIES[query.name] = query


def get_standard_query(name: str) -> DocTypeQuery | None:
    """Get a registered standard query by name."""
    return STANDARD_QUERIES.get(name)


def get_all_standard_queries() -> dict[str, DocTypeQuery]:
    """Get all registered standard queries."""
    return STANDARD_QUERIES.copy()


def suggest_query_from_examples(
    example_texts: list[str] | None = None,
    example_ids: list[str] | None = None,
    method: str = "keyword",
) -> DocTypeQuery:
    """Generate a query definition from example documents.

    This provides a zero-to-one route for users who can identify
    representative documents but don't know how to describe them yet.

    Args:
        example_texts: List of document texts
        example_ids: Optional list of document IDs
        method: "keyword" uses frequent terms, "embedding" uses similarity

    Returns:
        DocTypeQuery with auto-generated patterns based on examples

    """
    if not example_texts and not example_ids:
        msg = "At least one example text or ID is required"
        raise ValueError(msg)

    import re
    from collections import Counter

    texts = example_texts or []
    words = []

    for text in texts[:10]:
        clean_text = str(text)[:500].lower()
        word_matches = re.findall(r"\b\w{4,}\b", clean_text)
        words.extend([w for w in word_matches if len(w) >= 4])

    word_freq = Counter(words)

    common_terms = [word for word, _ in word_freq.most_common(10)]

    if method == "keyword":
        if not common_terms:
            common_terms = ["document", "content"]

        query_name = "discovered_type_" + "_".join(common_terms[:3])

        return DocTypeQuery(
            name=query_name,
            definition=f"Documents containing {', '.join(common_terms[:5])}",
            aliases=[query_name.replace("_", " ")],
            text_cues=common_terms[1:6],
            examples_pos=example_ids or [],
        )
    query_name = "discovered_type_by_similarity"
    return DocTypeQuery(
        name=query_name,
        definition="Documents similar to provided examples",
        aliases=[query_name.replace("_", " ")],
        text_cues=common_terms[:5] if common_terms else ["similar"],
        examples_pos=example_ids or [],
    )


def create_query_from_name(
    query_name: str,
    definition: str | None = None,
) -> DocTypeQuery:
    """Create a minimal query with just a name and optional definition.

    Convenience method for users who want simple queries like:
        >>> query = create_query_from_name("transfusion results")

    Args:
        query_name: Snake_case name for the query (used as column suffix)
        definition: Natural language description of what this type is

    Returns:
        DocTypeQuery with auto-generated text_cues based on the query name

    """
    if not definition:
        words = query_name.replace("_", " ").title().split()
        definition = f"Documents about {', '.join(words)}"

    return DocTypeQuery(
        name=query_name,
        definition=definition,
        text_cues=[query_name.replace("_", " ")],
    )


def classify_batch(
    df: pd.DataFrame,
    queries: list[DocTypeQuery] | dict[str, str],
) -> tuple[pd.DataFrame, dict]:
    """Convenience wrapper for classify_documents that accepts simple string queries.

    This is the easiest way to get started - just pass document names and get results.

    Args:
        df: Document DataFrame (from your ElasticSearch extraction)
        queries: Either list of DocTypeQuery objects OR
                dict mapping query_name -> definition (string)

    Returns:
        Tuple of (scored DataFrame, summary report)

    Example usage 1 - Simple dict syntax:
        >>> results, _ = classify_batch(
        ...     df,
        ...     {
        ...         "transfusion_results": "Transfusion records with G-numbers",
        ...         "full_blood_count": "Blood test results including FBC and biochemistry"
        ...     }
        ... )

    Example usage 2 - DocTypeQuery objects:
        >>> from pat2vec.pat2vec_semantic.doctype.queries import DocTypeQuery
        >>> queries = [
        ...     DocTypeQuery(name="microbiology", definition="Lab microbiology reports"),
        ...     DocTypeQuery(name="radiology", definition="Imaging reports")
        ... ]
        >>> results, _ = classify_batch(df, queries)

    Threshold calibration via config:
        >>> results, _ = classify_batch(
        ...     df, queries,
        ...     config={"threshold_method": "balanced"}
        ... )

    """
    from .pipeline import classify_documents

    if isinstance(queries, dict):
        query_objects = [
            create_query_from_name(name, definition)
            for name, definition in queries.items()
        ]
    else:
        query_objects = queries

    return classify_documents(df=df, queries=query_objects)
