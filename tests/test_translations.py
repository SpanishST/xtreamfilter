"""The texts of the interface: every language says all that the code shows, and nothing else."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "frontend" / "src"
I18N = SRC / "i18n"
LANGUAGES = ["fr", "es", "gl", "de", "it", "pt"]

STRING = r'"(?:[^"\\\n]|\\.)*"'


def _count_end(code: str, start: int) -> int:
    """Where the first argument of a call ends: its comma, outside any bracket."""
    depth = 0
    for index in range(start, len(code)):
        if code[index] in "([{":
            depth += 1
        elif code[index] in ")]}":
            depth -= 1
        elif code[index] == "," and depth == 0:
            return index + 1
    raise AssertionError(code[start : start + 80])


def texts_in(code: str) -> tuple[set[str], set[str]]:
    """The texts given to `t`, `rich` and `phrase`, and the plurals given to `tn`."""
    plain = {json.loads(text) for text in re.findall(rf"(?<![\w.])(?:t|rich|phrase)\(\s*({STRING})", code)}
    counted = set()
    for call in re.finditer(r"(?<![\w.])tn\(", code):
        forms = re.match(rf"\s*{STRING},\s*({STRING})", code[_count_end(code, call.end()) :])
        assert forms, f"`tn` wants two texts: {code[call.start() : call.start() + 120]}"
        counted.add(json.loads(forms[1]))
    return plain, counted


def server_messages() -> list[str]:
    code = (I18N / "server.ts").read_text(encoding="utf-8")
    listed = code[code.index("const MESSAGES = [") : code.index("] as const")]
    return [json.loads(text) for text in re.findall(rf"^  ({STRING}),$", listed, re.M)]


def used_texts() -> tuple[set[str], set[str]]:
    plain, counted = set(server_messages()), set()
    for path in sorted(SRC.rglob("*.ts*")):
        if path.parent != I18N and path.name != "schema.d.ts":
            found = texts_in(path.read_text(encoding="utf-8"))
            plain |= found[0]
            counted |= found[1]
    return plain, counted


def dictionary(language: str) -> dict[str, str | list[str]]:
    return json.loads((I18N / f"{language}.json").read_text(encoding="utf-8"))


def holes(text: str) -> list[str]:
    return sorted(re.findall(r"\{\w+\}", text))


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_language_has_every_text_and_no_other(language: str):
    plain, counted = used_texts()
    texts = dictionary(language)
    assert plain | counted == set(texts)
    assert {text for text, said in texts.items() if isinstance(said, list)} == counted - plain


@pytest.mark.parametrize("language", LANGUAGES)
def test_a_translation_fills_the_same_holes(language: str):
    for text, said in dictionary(language).items():
        for form in said if isinstance(said, list) else [said]:
            assert form.strip() == form != "", text
            assert holes(form) == holes(text), text
        if isinstance(said, list):
            assert len(said) == 2, text


def test_no_text_is_both_counted_and_not():
    plain, counted = used_texts()
    assert not plain & counted


def test_the_server_still_says_what_is_translated():
    """A message reworded on the server would show up in English."""
    code = "\n".join(path.read_text(encoding="utf-8") for path in (ROOT / "app").rglob("*.py"))
    # One text split over two lines of code, and the fields that fill it.
    code = re.sub(r'"\s*\n\s*f?"', "", code)
    browser = {"Request failed ({code})", "Failed to fetch", "NetworkError when attempting to fetch resource.", "Load failed"}
    # Said by the provider about an account.
    provider = {"Active", "Expired", "Banned", "Disabled"}
    for message in server_messages():
        if message not in browser | provider:
            for part in re.split(r"\{\w+\}", message):
                assert part.strip(" ,") in code, message


def test_the_scan_of_the_code_reads_every_form():
    code = 'a.t("no"); t(\n "one"); rich("two {x}", {}); phrase("three"); tn(f(a, [b, c]), "{n} file", "{n} files", { a })'
    assert texts_in(code) == ({"one", "two {x}", "three"}, {"{n} files"})
