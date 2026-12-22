"""Tell apart movies whose titles look alike: sequels, remakes, other editions."""
from __future__ import annotations

import re
from datetime import date

from app.services.filter_service import normalize_name

_WORDS = ("two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve")
_ROMAN = (
    "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x", "xi", "xii", "xiii", "xiv", "xv", "xvi", "xvii",
    "xviii", "xix", "xx",
)
_NUMBERS = {word: number for words in (_WORDS, _ROMAN) for number, word in enumerate(words, start=2)}
_TAG = re.compile(r"[(\[]([^)\]]*)[)\]]")
_PART = re.compile(r"\b(?:part|partie|parte|chapter|chapitre|vol|volume)\b", re.IGNORECASE)
_SOUND = re.compile(r"\b[2567]\.[01]\b")


def _is_year(number: int) -> bool:
    return 1900 <= number <= date.today().year + 2


def _tokens(text: str) -> list[str]:
    return re.split(r"[^a-z0-9]+", re.sub(r"(?<=\d),(?=\d{3})", "", text.lower()))


def title_facts(name: str) -> tuple[int | None, frozenset[int]]:
    """The year written in brackets, and the numbers that are part of the title.

    "1" is left out: "Rocky" and "Rocky 1" are the same movie.
    """
    name = _SOUND.sub(" ", name)
    tags = _TAG.findall(name)
    years = [int(tag) for tag in tags if re.fullmatch(r"\d{4}", tag.strip()) and _is_year(int(tag))]
    bare = _TAG.sub(" ", name)
    # normalize_name() drops a year at the end, which may belong to the title.
    words = _tokens(normalize_name(name)) + [word for word in _tokens(bare) if re.fullmatch(r"\d{4}", word)]
    for tag in tags:
        if _PART.search(tag):
            words += _tokens(tag)
    numbers = {int(word) if word.isdigit() else _NUMBERS.get(word, 0) for word in words}
    return (years[-1] if years else None), frozenset(numbers - {0, 1})


def title_year(name: str, other: str) -> int | None:
    """Year of *name*, also when it is written without brackets and *other* lacks it."""
    year, numbers = title_facts(name)
    if year is None:
        year = next((n for n in sorted(numbers - title_facts(other)[1]) if _is_year(n)), None)
    return year


def titles_conflict(wanted: str, found: str) -> bool:
    """Whether the years or the numbers of two titles say they are different movies."""
    numbers = title_facts(wanted)[1] ^ title_facts(found)[1]
    if any(not _is_year(number) for number in numbers):
        return True
    wanted_year, found_year = title_year(wanted, found), title_year(found, wanted)
    # Providers disagree by a year between a festival and the release.
    return wanted_year is not None and found_year is not None and abs(wanted_year - found_year) > 1
