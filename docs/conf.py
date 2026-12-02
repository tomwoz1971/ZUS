"""Konfiguracja Sphinx dla dokumentacji pakietu ``zus_db_utils``.

Formatka (strona tytułowa PDF, kolory, logo, stopka) oraz metadane
(autor, język polski, wersja odczytana z ``zus_db_utils.__version__``)
pochodzą ze wspólnego modułu :mod:`zus_szablon` w ``docs/_ext``.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))
sys.path.insert(0, os.path.abspath("_ext"))

import zus_szablon  # noqa: E402

# ---------------------------------------------------------------------------
# Projekt, wersja z modułu, język, HTML i PDF wg szablonu ZUS
# ---------------------------------------------------------------------------
zus_szablon.zastosuj(
    globals(),
    pakiet="zus_db_utils",
    temat="Biblioteka zus_db_utils",
    repozytorium="https://github.com/tomwoz1971/ZUS/",
)

# ---------------------------------------------------------------------------
# Rozszerzenia
# ---------------------------------------------------------------------------
extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.viewcode",
    "sphinx.ext.intersphinx",
    "sphinx.ext.autosummary",
    "sphinx.ext.todo",
]

exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

# ---------------------------------------------------------------------------
# Autodoc
# ---------------------------------------------------------------------------
autodoc_default_options = {
    "members": True,
    "undoc-members": False,
    "show-inheritance": True,
    "member-order": "bysource",
    "special-members": "__init__",
}
autodoc_typehints = "description"
autodoc_typehints_description_target = "documented"
autosummary_generate = True
todo_include_todos = True

# ---------------------------------------------------------------------------
# Intersphinx
# ---------------------------------------------------------------------------
intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "sqlalchemy": ("https://docs.sqlalchemy.org/en/20/", None),
    "pandas": ("https://pandas.pydata.org/docs/", None),
    "pydantic": ("https://docs.pydantic.dev/latest/", None),
}
