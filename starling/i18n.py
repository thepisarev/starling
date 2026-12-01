"""Telegram interface translations. Format user and session data only once."""
import os

from . import locale_core, locale_sessions, locale_notifications, locale_controls
from .language_default import DEFAULT_LANGUAGE


def _catalog(language):
    messages = {}
    for module in (locale_core, locale_sessions, locale_controls, locale_notifications):
        entries = getattr(module, language.upper())
        if messages.keys() & entries.keys():
            raise ValueError("Duplicate translation key in " + module.__name__)
        messages.update(entries)
    return messages


CATALOGS = {language: _catalog(language) for language in ("en", "ru")}


def bot_language() -> str:
    value = (os.environ.get("BOT_LANG") or os.environ.get("STARLING_LANG") or DEFAULT_LANGUAGE).strip().lower()
    if value not in CATALOGS:
        raise ValueError("BOT_LANG must be en or ru")
    return value


def tr(key: str, /, **values) -> str:
    return CATALOGS[bot_language()][key].format_map(values)
