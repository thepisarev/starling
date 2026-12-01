"""Translation contracts shared by the source and standalone builds."""
from string import Formatter

import pytest

from starling.i18n import CATALOGS, bot_language
from starling.language_default import DEFAULT_LANGUAGE


def test_catalog_parity():
    english = CATALOGS["en"]
    russian = CATALOGS["ru"]
    assert english.keys() == russian.keys()
    for key in english:
        assert not any("\u0400" <= char <= "\u052f" for char in english[key]), key
        fields = lambda text: sorted((field, spec, convert) for _, field, spec, convert
                                     in Formatter().parse(text) if field is not None)
        assert fields(english[key]) == fields(russian[key]), key


def test_language_selection(monkeypatch):
    monkeypatch.delenv("BOT_LANG", raising=False)
    monkeypatch.delenv("STARLING_LANG", raising=False)
    assert bot_language() == DEFAULT_LANGUAGE
    monkeypatch.setenv("STARLING_LANG", "en")
    assert bot_language() == "en"
    monkeypatch.setenv("BOT_LANG", "ru")
    assert bot_language() == "ru"
    monkeypatch.setenv("BOT_LANG", "fr")
    with pytest.raises(ValueError, match="BOT_LANG"):
        bot_language()
