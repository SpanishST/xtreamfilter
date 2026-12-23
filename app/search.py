"""Turn what is typed in Browse into a question for the index of the names (SQLite FTS5)."""
from __future__ import annotations

from app.services.filter_service import normalize_name

# "spiderman" is also looked for as "spider man". Outside these lengths, it would find anything.
_SPLIT_LENGTHS = range(4, 21)
_SHORTEST_END = 3


def _phrase(words: str) -> str:
    """Taken literally, whatever it holds."""
    escaped = words.replace('"', '""')
    return f'"{escaped}"'


def _terms(search: str) -> list[str]:
    terms = search.split()
    # The index does not know signs: "fast & furious" is "fast furious".
    return [term for term in terms if any(char.isalnum() for char in term)] or terms


def whole_words(search: str) -> str:
    return " AND ".join(map(_phrase, _terms(search)))


def word_starts(search: str) -> str:
    return " AND ".join(f"{_phrase(term)}*" for term in _terms(search))


def anywhere_close(search: str) -> str:
    """The widest question: each term starts a word, or two words that follow each other."""

    def ways(term: str) -> str:
        found = [term]
        if term.isalnum() and not term.isdigit() and len(term) in _SPLIT_LENGTHS:
            found += [f"{term[:at]} {term[at:]}" for at in range(1, len(term) - _SHORTEST_END + 1)]
        return "(" + " OR ".join(f"{_phrase(way)}*" for way in found) + ")"

    return " AND ".join(map(ways, _terms(search)))


def closeness(search: str) -> tuple[str, list[str]]:
    """The (SQL, params) to sort by first, for what anywhere_close() finds: the title itself, then whole words…"""
    in_index = "s.rowid IN (SELECT rowid FROM streams_fts WHERE streams_fts MATCH ?)"
    # A name_key is the cleaned name, "|", then the year.
    name = normalize_name(search)
    return (
        f"CASE WHEN ? != '' AND substr(s.name_key, 1, length(?) + 1) = ? || '|' THEN 0 "
        f"WHEN {in_index} THEN 1 WHEN {in_index} THEN 2 ELSE 3 END",
        [name, name, name, whole_words(search), word_starts(search)],
    )
