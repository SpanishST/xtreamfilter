"""Filter service — pure matching functions for include/exclude rules."""
from __future__ import annotations

import functools
import json
import re
import unicodedata
from collections.abc import Callable

_WHITESPACE_RE = re.compile(r"\s+")

# Group of the titles whose category the provider does not name.
UNKNOWN_GROUP = "Unknown"


@functools.lru_cache(maxsize=4096)
def _strip_accents(text: str) -> str:
    """Remove diacritical marks (accents) from *text* (cached)."""
    return "".join(
        c for c in unicodedata.normalize("NFD", text)
        if unicodedata.category(c) != "Mn"
    )


# Small cache for compiled regex patterns
@functools.lru_cache(maxsize=256)
def _compile_regex(pattern: str, flags: int) -> re.Pattern | None:
    try:
        return re.compile(pattern, flags)
    except re.error:
        return None


@functools.lru_cache(maxsize=4096)
def _normalise_filter_pattern(pattern: str, case_sensitive: bool) -> str:
    """Normalize a reusable non-regex filter pattern once."""
    if not case_sensitive:
        pattern = _strip_accents(pattern.lower())
    return _WHITESPACE_RE.sub(" ", pattern).strip()


def _normalise_filter_value(value: str, case_sensitive: bool) -> str:
    """Normalize a value using the same rules as filter matching."""
    if not case_sensitive:
        value = _strip_accents(value.lower())
    return _WHITESPACE_RE.sub(" ", value).strip()


def matches_filter(value: str, filter_rule: dict) -> bool:
    """Check if a value matches a filter rule."""
    match_type = filter_rule.get("match", "contains")

    if match_type == "all":
        return True

    pattern = filter_rule.get("value", "")
    case_sensitive = filter_rule.get("case_sensitive", False)

    if not pattern:
        return False

    # Regex matching intentionally uses the original value and pattern.
    if match_type == "regex":
        try:
            flags = 0 if case_sensitive else re.IGNORECASE
            compiled = _compile_regex(pattern, flags)
            if compiled is None:
                return False
            return bool(compiled.search(value))
        except re.error:
            return False

    test_value = _normalise_filter_value(value, case_sensitive)
    test_pattern = _normalise_filter_pattern(pattern, case_sensitive)
    if not test_pattern:
        return False

    if match_type == "exact":
        return test_value == test_pattern
    elif match_type == "starts_with":
        return test_value.startswith(test_pattern)
    elif match_type == "ends_with":
        return test_value.endswith(test_pattern)
    elif match_type == "contains":
        return test_pattern in test_value
    elif match_type == "not_contains":
        return test_pattern not in test_value
    return False


def split_rules(filter_rules: list[dict] | None) -> tuple[list[dict], list[dict]]:
    """The keep rules, and the hide rules that remove from what they keep.

    "Hide everything" is where a selection starts from: as soon as a keep rule
    exists it chooses what comes back, so hiding everything has no more to say.
    """
    includes = [r for r in filter_rules or () if r.get("type") == "include"]
    excludes = [r for r in filter_rules or () if r.get("type") == "exclude"]
    if includes:
        excludes = [r for r in excludes if r.get("match") != "all"]
    return includes, excludes


def has_rules(sources: list[dict], content_types: list[str]) -> bool:
    """Whether a source has at least one rule for these types."""
    return any(
        ((source.get("filters") or {}).get(content_type) or {}).get(target)
        for source in sources
        for content_type in content_types
        for target in ("groups", "channels")
    )


def compile_filter_rules(filter_rules: list[dict] | None):
    """Compile the include/exclude partition for repeated value checks."""
    include_rules, exclude_rules = split_rules(filter_rules)
    result_cache: dict[str, bool] = {}

    def predicate(value: str) -> bool:
        cached = result_cache.get(value)
        if cached is not None:
            return cached
        if include_rules and not any(matches_filter(value, rule) for rule in include_rules):
            result = False
        else:
            result = not any(matches_filter(value, rule) for rule in exclude_rules)
        if len(result_cache) >= 4096:
            result_cache.clear()
        result_cache[value] = result
        return result

    return predicate


def should_include(value: str, filter_rules: list[dict]) -> bool:
    """Determine if a value should be included based on filter rules.

    Semantics:
      1. If there are include rules, the value must match at least one of
         them to be retained.  (No include rules ⇒ everything is retained.)
      2. From the retained set, any value matching an exclude rule is removed.

    In other words: **include first, then exclude**.  "Hide everything" is not
    an exclude rule like the others: see split_rules().
    """
    include_rules, exclude_rules = split_rules(filter_rules)

    # Step 1 — include gate: if include rules exist the value must match one.
    if include_rules:
        included = any(matches_filter(value, rule) for rule in include_rules)
        if not included:
            return False

    # Step 2 — exclude gate: reject if any exclude rule matches.
    for rule in exclude_rules:
        if matches_filter(value, rule):
            return False

    return True


def normalize_name(name: str) -> str:
    """Normalize a title for fuzzy comparison.

    Strips common channel/source prefixes, language suffixes/tags, quality markers,
    and accents so that e.g. 'A+ - Hijack (2023) (GB)', 'FR - Hijack (2023) (GB)',
    and 'Hijack_fr' are all compared on their core title.
    """
    n = name.strip().lower()
    # Strip accents
    n = "".join(c for c in unicodedata.normalize("NFD", n) if unicodedata.category(c) != "Mn")
    # Remove common channel/source prefixes
    for _ in range(3):
        m = re.match(r"^(\S{1,4})\s*-\s+", n)
        if not m:
            m = re.match(r"^(\S*[\d+]\S*)\s*-\s+", n)
            if m and len(m.group(1)) > 10:
                m = None
        if not m:
            m = re.match(r"^(\S{1,4})\s+-\S+\s+", n)
        if not m:
            m = re.match(r"^([A-Za-z0-9+]{1,4}):\s+", n)
        if m:
            n = n[m.end():]
        else:
            break
    # Strip trailing language suffixes
    n = re.sub(
        r"[_-](fr|en|de|es|it|pt|nl|pl|ar|tr|jp|kr|gb|us|br|as|vost|vostfr|multi)\s*$",
        "",
        n,
    )
    # Remove parenthesized/bracketed tags
    n = re.sub(r"\s*[\(\[][^)\]]*[\)\]]\s*", " ", n)
    # Remove trailing language/region codes
    n = re.sub(
        r"\s+(?:(?:fr|en|de|es|it|pt|nl|pl)(?:-(?:fr|en|de|es|it|pt|nl|pl))?)\s*$",
        "",
        n,
    )
    # Remove quality / codec tags
    n = re.sub(
        r"\b(4k|uhd|fhd|hd|sd|hdr|hdr10|dolby|atmos|hevc|h\.?265|h\.?264|x264|x265|"
        r"bluray|blu-ray|webrip|web-dl|remux|multi|vf|vo|vost|vostfr|french|english|"
        r"truefrench|cam|ts|md)\b",
        "",
        n,
        flags=re.IGNORECASE,
    )
    # Remove trailing year patterns
    n = re.sub(r"\s*-\s*\d{4}\s*$", "", n)
    n = re.sub(r"\s+\d{4}\s*$", "", n)
    # Collapse whitespace
    n = re.sub(r"\s+", " ", n).strip()
    # Remove leading/trailing punctuation
    n = re.sub(r"^[\s\-\|\.:]+", "", n)
    n = re.sub(r"[\s\-\|\.:]+$", "", n)
    return n


def build_category_map(categories: list) -> dict:
    """Build a category_id -> category_name map."""
    cat_map = {}
    for cat in categories:
        if isinstance(cat, dict):
            cat_map[str(cat.get("category_id", ""))] = cat.get("category_name", "")
        elif isinstance(cat, str):
            cat_map[cat] = cat
    return cat_map


def safe_get_category_name(cat) -> str:
    if isinstance(cat, dict):
        return cat.get("category_name", "")
    elif isinstance(cat, str):
        return cat
    return ""


def safe_get_category_id(cat) -> str:
    if isinstance(cat, dict):
        return cat.get("category_id", "")
    elif isinstance(cat, str):
        return cat
    return ""


def safe_copy_category(cat) -> dict:
    if isinstance(cat, dict):
        return cat.copy()
    elif isinstance(cat, str):
        return {"category_id": cat, "category_name": cat}
    return {"category_id": "", "category_name": ""}


# ---------------------------------------------------------------------------
# SQL pushdown for source-filter rules
# ---------------------------------------------------------------------------
#
# Source include/exclude rules are normally applied in Python after fetching
# rows, which forces full-catalog scans.  When every active rule is a
# translatable type (exact/contains/not_contains/starts_with/ends_with/all,
# case-insensitive), the route can instead embed an equivalent SQL predicate.
# The XF_NORM() scalar function mirrors the Python-side normalization
# (lowercase + accent-strip + whitespace-collapse) so results match
# should_include()/matches_filter() exactly, including accented values.

XF_NORM = "xf_filter_norm"
# matches_filter() itself, for the rules that XF_NORM() cannot express.
XF_MATCH = "xf_filter_match"
# should_include(), for a whole list of rules: a title is only looked at once.
XF_KEEP = "xf_filter_keep"
_KEEP_MEMO_CAP = 4096

_TRANSLATABLE_MATCH_TYPES = {
    "exact", "contains", "not_contains", "starts_with", "ends_with", "all",
}

_NORM_MEMO_CAP = 20000
# Shared across connections/requests: real catalogs repeat group names
# heavily between rows and between queries, so the memo hit rate is high.
_NORM_MEMO: dict[str, str] = {}


def make_xf_norm() -> callable:
    """Build the deterministic normalization function used by XF_NORM()."""

    def xf_norm(raw) -> str:
        text = raw if isinstance(raw, str) else ("" if raw is None else str(raw))
        cached = _NORM_MEMO.get(text)
        if cached is not None:
            return cached
        if text.isascii():
            # Hot path: no accent to look for. split() knows the same spaces.
            value = " ".join(text.lower().split())
        else:
            value = _normalise_filter_value(text, False)
        if len(_NORM_MEMO) >= _NORM_MEMO_CAP:
            _NORM_MEMO.clear()
        _NORM_MEMO[text] = value
        return value

    return xf_norm


def _xf_match(value, match_type: str, pattern: str, case_sensitive: int) -> bool:
    rule = {"match": match_type, "value": pattern, "case_sensitive": bool(case_sensitive)}
    return matches_filter(value or "", rule)


def _compile_test(rule: dict) -> Callable[[str, str], bool]:
    """matches_filter() for one rule, as a function of the value and of its normalised form."""
    match_type = rule.get("match", "contains")
    if match_type in _TRANSLATABLE_MATCH_TYPES and not rule.get("case_sensitive"):
        if match_type == "all":
            return lambda _value, _norm: True
        pattern = _normalise_filter_pattern(str(rule.get("value") or ""), False)
        if not pattern:
            return lambda _value, _norm: False
        return {
            "exact": lambda _value, norm: norm == pattern,
            "contains": lambda _value, norm: pattern in norm,
            "not_contains": lambda _value, norm: pattern not in norm,
            "starts_with": lambda _value, norm: norm.startswith(pattern),
            "ends_with": lambda _value, norm: norm.endswith(pattern),
        }[match_type]
    return lambda value, _norm: matches_filter(value, rule)


@functools.lru_cache(maxsize=256)
def _compile_keep(rules_json: str) -> Callable[[str | None], bool]:
    include_rules, exclude_rules = split_rules(json.loads(rules_json))
    includes = [_compile_test(rule) for rule in include_rules]
    excludes = [_compile_test(rule) for rule in exclude_rules]
    norm_of = make_xf_norm()
    known: dict[str, bool] = {}  # thousands of titles share the name of their group

    def keep(value: str | None) -> bool:
        value = value or ""
        answer = known.get(value)
        if answer is None:
            norm = norm_of(value)
            answer = (not includes or any(test(value, norm) for test in includes)) and not any(
                test(value, norm) for test in excludes
            )
            if len(known) >= _KEEP_MEMO_CAP:
                known.clear()
            known[value] = answer
        return answer

    return keep


def _xf_keep(value, rules_json: str) -> bool:
    return _compile_keep(rules_json)(value)


def register_filter_functions(conn) -> None:
    """Attach the functions of the rules to a SQLite connection (idempotent, cheap)."""
    conn.create_function(XF_KEEP, 2, _xf_keep, deterministic=True)
    conn.create_function(XF_NORM, 1, make_xf_norm(), deterministic=True)
    conn.create_function(XF_MATCH, 4, _xf_match, deterministic=True)


def rule_to_sql(field_expr: str, rule: dict) -> tuple[str, list]:
    """SQL condition with the same answer as matches_filter()."""
    atom = _norm_atom(field_expr, rule)
    if atom is not None:
        return atom
    params = [rule.get("match", "contains"), str(rule.get("value") or ""), int(bool(rule.get("case_sensitive")))]
    return f"{XF_MATCH}({field_expr}, ?, ?, ?)", params


def _norm_atom(field_expr: str, rule: dict) -> tuple[str, list] | None:
    """Translate one rule into (sql_fragment, params) or None if untranslatable."""
    match_type = rule.get("match", "contains")
    if match_type not in _TRANSLATABLE_MATCH_TYPES or rule.get("case_sensitive"):
        return None
    raw_value = str(rule.get("value") or "")
    if match_type == "all":
        # The caller applies NOT(...) to exclude rules, so this must represent
        # a matching expression that is always true in either position.
        return ("1", [])
    if not _normalise_filter_pattern(raw_value, False):
        # Empty patterns never match in matches_filter().
        return ("0", [])

    norm_expr = f"{XF_NORM}({field_expr})"
    norm_param = f"{XF_NORM}(?)"
    params: list = [raw_value]

    if match_type == "exact":
        return (f"{norm_expr} = {norm_param}", params)
    if match_type == "contains":
        return (f"instr({norm_expr}, {norm_param}) > 0", params)
    if match_type == "not_contains":
        return (f"instr({norm_expr}, {norm_param}) = 0", params)
    if match_type == "starts_with":
        sql = f"substr({norm_expr}, 1, length({norm_param})) = {norm_param}"
        return (sql, [raw_value, raw_value])
    if match_type == "ends_with":
        sql = f"substr({norm_expr}, -length({norm_param})) = {norm_param}"
        return (sql, [raw_value, raw_value])
    return None


def _field_predicate(field_expr: str, rules: list[dict] | None) -> tuple[str, list]:
    """SQL of should_include() for one field; ('1', []) when no rules apply."""
    include_rules, exclude_rules = split_rules(rules)
    if not include_rules and not exclude_rules:
        return "1", []
    fields = ("type", "match", "value", "case_sensitive")
    kept = [{name: rule[name] for name in fields if name in rule} for rule in include_rules + exclude_rules]
    return f"{XF_KEEP}({field_expr}, ?)", [json.dumps(kept)]


def source_rules_predicate(
    sources_config: dict,
    content_types: list[str],
) -> tuple[str, list] | None:
    """Build a WHERE fragment applying every source's rules across types.

    Returns None when there is no source or no type to look at.
    """
    if not sources_config or not content_types:
        return None
    terms: list[str] = []
    params: list = []
    for source_id, source_cfg in sources_config.items():
        all_filters = source_cfg.get("filters") or {}
        for content_type in content_types:
            content_filters = all_filters.get(content_type) or {}
            group_pred = _field_predicate("s.group_name", content_filters.get("groups"))
            name_pred = _field_predicate("s.name", content_filters.get("channels"))
            # The "+" keeps SQLite from searching each source on its own, which is slower.
            term = "(+s.source_id = ? AND +s.content_type = ?"
            term_params: list = [source_id, content_type]
            if group_pred[0] != "1":
                term += f" AND {group_pred[0]}"
                term_params.extend(group_pred[1])
            if name_pred[0] != "1":
                term += f" AND {name_pred[0]}"
                term_params.extend(name_pred[1])
            terms.append(term + ")")
            params.extend(term_params)
    if not terms:
        return None
    return ("(" + " OR ".join(terms) + ")", params)
