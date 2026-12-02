"""Backendy baz danych obsługiwane przez :mod:`zus_db_utils`.

Każdy backend opakowuje silnik SQLAlchemy (:class:`~sqlalchemy.engine.Engine`)
i deklaruje zbiór wspieranych strategii zapisu.

.. moduleauthor:: Tomasz Woźniak
"""

from zus_db_utils.backends.base import Backend
from zus_db_utils.backends.mssql import MSSQLBackend
from zus_db_utils.backends.postgres import PostgresBackend
from zus_db_utils.backends.sqlite import SQLiteBackend

__all__ = [
    "Backend",
    "MSSQLBackend",
    "PostgresBackend",
    "SQLiteBackend",
]
