"""BM25 keyword search implementation for local document retrieval."""

import re

import numpy as np
import pandas as pd


class LocalKeywordSearch:
    """Local BM25 keyword search without Elasticsearch dependency."""

    def __init__(
        self,
        documents_df: pd.DataFrame,
        text_column: str = "body_analysed",
        tokenizer_pattern: str | None = None,
    ):
        """Initialize keyword search index."""
        self.text_column = text_column
        self.documents_df = documents_df.copy()

        if tokenizer_pattern is None:
            self.tokenizer_pattern = r"\b[a-z0-9]+(?:-[a-z0-9]+)*\b"
        else:
            self.tokenizer_pattern = tokenizer_pattern

        self.corpus = documents_df[text_column].fillna("").tolist()

        import rank_bm25

        tokenized_corpus = [self._tokenize(doc) for doc in self.corpus]
        self.bm25 = rank_bm25.BM25Okapi(tokenized_corpus)
        self.tokenized_corpus = tokenized_corpus

    def _tokenize(self, text: str) -> list[str]:
        """Tokenize text using BM25-friendly regex pattern."""
        if not isinstance(text, str):
            return []

        text_lower = text.lower()
        return re.findall(self.tokenizer_pattern, text_lower)

    def search(
        self,
        query: str,
        top_k: int = 100,
    ) -> pd.DataFrame:
        """Search documents by keyword query."""
        tokenized_query = self._tokenize(query)
        scores = self.bm25.get_scores(tokenized_query)

        results_df = self.documents_df.copy()
        results_df["keyword_score"] = scores

        # BM25 can return negative scores; sort by score and return top_k
        if len(results_df) == 0:
            return results_df.iloc[:0]

        return results_df.nlargest(top_k, "keyword_score")

    def bool_search(
        self,
        query: str,
        top_k: int = 100,
    ) -> pd.DataFrame:
        """Boolean search with AND/OR/NOT logic."""
        parsed = self.parse_boolean_query(query)

        scores = np.zeros(len(self.corpus))

        for doc_idx, tokenized_doc in enumerate(self.tokenized_corpus):
            score = self._evaluate_parsed_query(parsed, tokenized_doc)
            scores[doc_idx] = score

        results_df = self.documents_df.copy()
        results_df["keyword_score"] = scores

        return results_df.nlargest(top_k, "keyword_score")

    def parse_boolean_query(
        self,
        query: str,
    ) -> dict:
        """Parse boolean query into normalized structure."""

        def find_operator_at_depth(q: str, operator: str) -> int:
            """Find position of top-level (depth=0) operator occurrence."""
            depth = 0
            op_upper = operator.upper()
            i = 0

            while i < len(q):
                char = q[i]

                if char == "(":
                    depth += 1
                elif char == ")":
                    depth -= 1
                elif depth == 0 and q[i : i + len(operator)].upper() == op_upper:
                    return i

                i += 1

            return -1

        def parse_expression(expr: str) -> dict:
            expr = expr.strip()

            # Strip matching outer parens recursively
            while len(expr) >= 2 and expr[0] == "(" and expr[-1] == ")":
                inner_depth = 0
                matched = True

                for i, char in enumerate(expr):
                    if char == "(":
                        inner_depth += 1
                    elif char == ")":
                        inner_depth -= 1
                        if inner_depth == 0 and i != len(expr) - 1:
                            matched = False
                            break

                if not matched:
                    break

                # Strip outer parens
                stripped = expr[1:-1].strip()

                # Prevent infinite loop
                if stripped == expr:
                    break

                expr = stripped

            # Find top-level AND first (higher precedence)
            and_pos = find_operator_at_depth(expr, "AND")
            if and_pos > 0:
                left = expr[:and_pos].strip()
                right = expr[and_pos + len("AND") :].strip()

                return {
                    "type": "and",
                    "children": [parse_expression(left), parse_expression(right)],
                }

            # Find top-level OR
            or_pos = find_operator_at_depth(expr, "OR")
            if or_pos > 0:
                left = expr[:or_pos].strip()
                right = expr[or_pos + len("OR") :].strip()

                return {
                    "type": "or",
                    "children": [parse_expression(left), parse_expression(right)],
                }

            # Check for NOT
            if expr.upper().startswith("NOT "):
                child = expr[4:].strip()
                return {"type": "not", "child": parse_expression(child)}

            # Return term
            terms = _extract_terms_local(expr)
            return {"type": "term", "value": terms}

        def _extract_terms_local(q: str) -> list[str]:
            terms = []
            in_quote = False
            current_term = ""
            i = 0

            while i < len(q):
                char = q[i]

                if char == '"':
                    if in_quote:
                        in_quote = False
                        if current_term.strip():
                            terms.append(current_term.strip().lower())
                            current_term = ""
                    else:
                        in_quote = True
                elif not in_quote and char == " ":
                    if current_term.strip():
                        terms.extend(self._tokenize(current_term.strip()))
                        current_term = ""
                else:
                    current_term += char

                i += 1

            if current_term.strip():
                if not terms or terms[-1] != current_term.strip().lower():
                    terms.extend(self._tokenize(current_term.strip()))

            return list(set(terms))

        parsed = parse_expression(query)
        parsed["extract_terms"] = _extract_terms_local

        return parsed

    def _evaluate_parsed_query(
        self,
        parsed: dict,
        tokenized_doc: list[str],
    ) -> float:
        """Evaluate parsed boolean query against a document."""
        if parsed["type"] == "term":
            terms = self._extract_terms_from_parsed(parsed)
            all_match = all(term in tokenized_doc for term in terms)
            some_match = any(term in tokenized_doc for term in terms)

            if all_match:
                return 1.0
            if some_match:
                match_count = sum(1 for t in terms if t in tokenized_doc)
                return match_count / len(terms) if terms else 0
            return 0.0

        if parsed["type"] == "and":
            score = 1.0
            for child in parsed.get("children", []):
                child_score = self._evaluate_parsed_query(child, tokenized_doc)
                score *= child_score
            return score

        if parsed["type"] == "or":
            scores = [
                self._evaluate_parsed_query(c, tokenized_doc)
                for c in parsed.get("children", [])
            ]
            return max(scores) if scores else 0.0

        if parsed["type"] == "not":
            child_score = self._evaluate_parsed_query(
                parsed.get("child", {}),
                tokenized_doc,
            )
            return 1.0 - child_score

        return 0.0

    def _extract_terms_from_parsed(self, parsed: dict) -> list[str]:
        """Extract all terms from a parsed query node."""
        if parsed["type"] == "term":
            result = []
            for part in parsed.get("value", []):
                result.extend(part.split() if isinstance(part, str) else [part])
            return list(set(result))

        if parsed["type"] == "and" or parsed["type"] == "or":
            all_terms = []
            for child in parsed.get("children", []):
                all_terms.extend(self._extract_terms_from_parsed(child))
            return list(set(all_terms))

        return []
