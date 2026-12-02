"""Odczyt danych zapisanych strategią ``incremental_quantity``.

Funkcje zwracają bieżący stan (:func:`read_current`), snapshoty na siatce
czasu (:func:`read_snapshots`) oraz przyrosty między krokami
(:func:`read_increments`). Wspierane dialekty: SQLite, PostgreSQL, MS SQL.
Znaczniki czasu w bazie są w UTC, w wynikach — w strefie ``Europe/Warsaw``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Union
from zoneinfo import ZoneInfo

import pandas as pd
from sqlalchemy import MetaData, Table, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.sql.elements import TextClause

from zus_db_utils.exceptions import SchemaValidationError, UnsupportedStrategyError

Step = Union[Literal["hour", "day", "week"], timedelta]

LOCAL_TZ = ZoneInfo("Europe/Warsaw")
SUPPORTED_DIALECTS = frozenset({"sqlite", "postgresql", "mssql"})


def read_current(
    engine: Engine,
    table: str,
    keys: list[str],
    *,
    quantity_col: str = "ilosc",
    valid_from_col: str = "data_od",
    valid_to_col: str = "data_do",
    filters: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Zwraca aktualnie obowiazujace ilosci (rekordy z ``valid_to IS NULL``).

    :param engine: silnik SQLAlchemy (SQLite lub PostgreSQL)
    :param table: nazwa tabeli docelowej
    :param keys: kolumny klucza biznesowego
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna poczatku waznosci
    :param valid_to_col: kolumna konca waznosci
    :param filters: opcjonalne filtry ``{kolumna: wartosc}``; skalar → ``=``,
        lista/krotka → ``IN``
    :returns: DataFrame z kolumnami ``keys + [quantity_col, valid_from_col]``;
        ``valid_from_col`` skonwertowany z UTC do ``Europe/Warsaw``
    :raises SchemaValidationError: gdy tabela nie ma wymaganych kolumn
    :raises UnsupportedStrategyError: gdy dialekt nie jest wspierany
    :raises ValueError: gdy filters odwoluje sie do nieistniejacych kolumn
    """
    _ensure_supported_dialect(engine)
    tbl = _reflect_and_validate(engine, table, keys, quantity_col, valid_from_col, valid_to_col)

    cols = [tbl.c[k] for k in keys] + [tbl.c[quantity_col], tbl.c[valid_from_col]]
    stmt = select(*cols).where(tbl.c[valid_to_col].is_(None))

    if filters:
        _validate_filters(filters, {c.name for c in tbl.columns})
        for col, val in filters.items():
            if isinstance(val, (list, tuple)):
                if not val:
                    raise ValueError(f"Filtr IN dla kolumny {col!r} nie moze byc pusta lista")
                stmt = stmt.where(tbl.c[col].in_(val))
            else:
                stmt = stmt.where(tbl.c[col] == val)

    with engine.connect() as conn:
        df = pd.read_sql_query(stmt, conn)

    df[valid_from_col] = _utc_to_local(df[valid_from_col])
    return df


def read_snapshots(
    engine: Engine,
    table: str,
    keys: list[str],
    start: datetime,
    end: datetime,
    step: Step,
    *,
    quantity_col: str = "ilosc",
    valid_from_col: str = "data_od",
    valid_to_col: str = "data_do",
    filters: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Zwraca snapshoty wartosci na koniec kazdego kroku w ``[start, end]``.

    Dla danego ``ts`` aktywny jest rekord spelniajacy
    ``valid_from <= ts AND (valid_to IS NULL OR ts < valid_to)``.
    Klucze bez aktywnego rekordu w danym ``ts`` sa pomijane.

    :param engine: silnik SQLAlchemy (SQLite lub PostgreSQL)
    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param start: poczatek siatki czasu (UTC; naive lub aware)
    :param end: koniec siatki (wlacznie)
    :param step: ``"hour" | "day" | "week"`` lub ``timedelta``
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :param filters: opcjonalne filtry ``{kolumna: wartosc}``; skalar → ``=``,
        lista/krotka → ``IN``
    :returns: DataFrame z kolumnami ``keys + ["ts", quantity_col]``;
        ``ts`` w tz ``Europe/Warsaw``
    :raises SchemaValidationError: gdy tabela nie ma wymaganych kolumn
    :raises UnsupportedStrategyError: gdy dialekt nie jest wspierany
    :raises ValueError: gdy ``step`` jest niepoprawny lub filters odwoluje sie
        do nieistniejacych kolumn
    """
    _ensure_supported_dialect(engine)
    tbl = _reflect_and_validate(engine, table, keys, quantity_col, valid_from_col, valid_to_col)

    resolved_filters = filters or {}
    if resolved_filters:
        _validate_filters(resolved_filters, {c.name for c in tbl.columns})

    builder_by_dialect = {
        "sqlite": _snapshots_sql_sqlite,
        "postgresql": _snapshots_sql_postgresql,
        "mssql": _snapshots_sql_mssql,
    }
    sql, params = builder_by_dialect[engine.dialect.name](
        table, keys, quantity_col, valid_from_col, valid_to_col, start, end, step,
        resolved_filters,
    )

    with engine.connect() as conn:
        df = pd.read_sql_query(sql, conn, params=params)

    df["ts"] = _utc_to_local(df["ts"])
    return df


def read_increments(
    engine: Engine,
    table: str,
    keys: list[str],
    start: datetime,
    end: datetime,
    step: Step,
    *,
    quantity_col: str = "ilosc",
    valid_from_col: str = "data_od",
    valid_to_col: str = "data_do",
    filters: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Zwraca przyrost ``ilosc`` wzgledem poprzedniego kroku per klucz.

    Implementacja: :func:`read_snapshots` + ``DataFrame.groupby(keys).diff()``.
    Pierwszy krok kazdego klucza ma ``przyrost = NaN`` (brak baseline'u).

    :param engine: silnik SQLAlchemy (SQLite, PostgreSQL lub MS SQL)
    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param start: początek siatki czasu (UTC; naive lub aware)
    :param end: koniec siatki (włącznie)
    :param step: ``"hour" | "day" | "week"`` lub ``timedelta``
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :param filters: opcjonalne filtry ``{kolumna: wartosc}``; skalar → ``=``,
        lista/krotka → ``IN``
    :returns: DataFrame z kolumnami ``keys + ["ts", "przyrost"]``
    :raises SchemaValidationError: gdy tabela nie ma wymaganych kolumn
    :raises UnsupportedStrategyError: gdy dialekt nie jest wspierany
    :raises ValueError: gdy ``step`` jest niepoprawny lub filters odwołuje się
        do nieistniejących kolumn
    """
    snaps = read_snapshots(
        engine,
        table,
        keys,
        start,
        end,
        step,
        quantity_col=quantity_col,
        valid_from_col=valid_from_col,
        valid_to_col=valid_to_col,
        filters=filters,
    )
    snaps = snaps.sort_values([*keys, "ts"]).reset_index(drop=True)
    snaps["przyrost"] = snaps.groupby(keys, sort=False)[quantity_col].diff()
    result = snaps.drop(columns=[quantity_col])
    assert isinstance(result, pd.DataFrame)
    return result


def _ensure_supported_dialect(engine: Engine) -> None:
    """Sprawdza, czy dialekt silnika jest wspierany przez procedury odczytu.

    :param engine: silnik SQLAlchemy
    :raises UnsupportedStrategyError: gdy dialekt spoza :data:`SUPPORTED_DIALECTS`
    """
    if engine.dialect.name not in SUPPORTED_DIALECTS:
        raise UnsupportedStrategyError(
            f"Procedury query wspieraja: {sorted(SUPPORTED_DIALECTS)} "
            f"(jest: {engine.dialect.name})"
        )


def _reflect_and_validate(
    engine: Engine,
    table: str,
    keys: list[str],
    quantity_col: str,
    valid_from_col: str,
    valid_to_col: str,
) -> Table:
    """Odczytuje strukturę tabeli z bazy i sprawdza obecność wymaganych kolumn.

    :param engine: silnik SQLAlchemy
    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :returns: odbita (reflected) tabela SQLAlchemy
    :raises SchemaValidationError: gdy brakuje którejś z wymaganych kolumn
    """
    metadata = MetaData()
    tbl = Table(table, metadata, autoload_with=engine)
    required = set(keys) | {quantity_col, valid_from_col, valid_to_col}
    actual = {c.name for c in tbl.columns}
    missing = required - actual
    if missing:
        raise SchemaValidationError(
            f"Tabela {tbl.name!r} nie ma wymaganych kolumn: {sorted(missing)}"
        )
    return tbl


def _validate_filters(filters: dict[str, Any], valid_cols: set[str]) -> None:
    """Sprawdza, że wszystkie klucze filtrów istnieją jako kolumny tabeli.

    :param filters: filtry ``{kolumna: wartość}``
    :param valid_cols: nazwy kolumn tabeli
    :raises ValueError: gdy filtr odwołuje się do nieistniejącej kolumny
    """
    unknown = set(filters) - valid_cols
    if unknown:
        raise ValueError(f"Nieznane kolumny w filters: {sorted(unknown)}")


def _build_filter_sql(
    filters: dict[str, Any], alias: str = "t"
) -> tuple[str, dict[str, Any]]:
    """Buduje fragment SQL WHERE i parametry dla filtrów równości/IN.

    :param filters: filtry ``{kolumna: wartość}``; skalar → ``=``,
        lista/krotka → ``IN``
    :param alias: alias tabeli używany w zapytaniu
    :returns: krotka ``(fragment_sql, params)``; fragment zaczyna sie od
        ``AND`` jesli filtry niepuste, inaczej pusty string
    :raises ValueError: gdy lista wartosci IN jest pusta
    """
    parts: list[str] = []
    params: dict[str, Any] = {}
    for col, val in filters.items():
        param_key = f"f_{col}"
        if isinstance(val, (list, tuple)):
            if not val:
                raise ValueError(f"Filtr IN dla kolumny {col!r} nie moze byc pusta lista")
            placeholders = ", ".join(f":{param_key}_{i}" for i in range(len(val)))
            parts.append(f"{alias}.{col} IN ({placeholders})")
            for i, v in enumerate(val):
                params[f"{param_key}_{i}"] = v
        else:
            parts.append(f"{alias}.{col} = :{param_key}")
            params[param_key] = val
    fragment = ("\nAND " + "\nAND ".join(parts)) if parts else ""
    return fragment, params


def _snapshots_sql_sqlite(
    table: str,
    keys: list[str],
    quantity_col: str,
    valid_from_col: str,
    valid_to_col: str,
    start: datetime,
    end: datetime,
    step: Step,
    filters: dict[str, Any],
) -> tuple[TextClause, dict[str, Any]]:
    """Buduje zapytanie snapshotów dla dialektu SQLite.

    Siatka czasu generowana rekurencyjnym CTE, porównania przez ``julianday``.

    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :param start: początek siatki czasu
    :param end: koniec siatki czasu (włącznie)
    :param step: krok siatki — ``"hour" | "day" | "week"`` lub ``timedelta``
    :param filters: filtry ``{kolumna: wartość}`` (może być pusty słownik)
    :returns: krotka ``(zapytanie, parametry)`` gotowa dla ``pd.read_sql_query``
    :raises ValueError: gdy ``step`` jest niepoprawny lub lista IN jest pusta
    """
    modifier = _step_to_sqlite_modifier(step)
    key_cols = ", ".join(f"t.{k}" for k in keys)
    filter_clause, filter_params = _build_filter_sql(filters)

    sql = text(f"""
        WITH RECURSIVE grid(ts) AS (
            SELECT :start_dt
            UNION ALL
            SELECT datetime(ts, :step_mod) FROM grid
            WHERE datetime(ts, :step_mod) <= :end_dt
        )
        SELECT
            {key_cols},
            g.ts AS ts,
            t.{quantity_col} AS {quantity_col}
        FROM grid g
        JOIN {table} t
          ON julianday(t.{valid_from_col}) <= julianday(g.ts)
         AND (t.{valid_to_col} IS NULL OR julianday(t.{valid_to_col}) > julianday(g.ts))
        {filter_clause}
        ORDER BY {key_cols}, g.ts
    """)
    params: dict[str, Any] = {
        "start_dt": _to_iso_utc(start),
        "end_dt": _to_iso_utc(end),
        "step_mod": modifier,
        **filter_params,
    }
    return sql, params


def _snapshots_sql_postgresql(
    table: str,
    keys: list[str],
    quantity_col: str,
    valid_from_col: str,
    valid_to_col: str,
    start: datetime,
    end: datetime,
    step: Step,
    filters: dict[str, Any],
) -> tuple[TextClause, dict[str, Any]]:
    """Buduje zapytanie snapshotów dla dialektu PostgreSQL.

    Siatka czasu generowana funkcją ``generate_series``.

    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :param start: początek siatki czasu
    :param end: koniec siatki czasu (włącznie)
    :param step: krok siatki — ``"hour" | "day" | "week"`` lub ``timedelta``
    :param filters: filtry ``{kolumna: wartość}`` (może być pusty słownik)
    :returns: krotka ``(zapytanie, parametry)`` gotowa dla ``pd.read_sql_query``
    :raises ValueError: gdy ``step`` jest niepoprawny lub lista IN jest pusta
    """
    interval = _step_to_postgres_interval(step)
    key_cols = ", ".join(f"t.{k}" for k in keys)
    filter_clause, filter_params = _build_filter_sql(filters)

    sql = text(f"""
        SELECT
            {key_cols},
            g.ts AS ts,
            t.{quantity_col} AS {quantity_col}
        FROM generate_series(
            CAST(:start_dt AS timestamp),
            CAST(:end_dt AS timestamp),
            CAST(:step_interval AS interval)
        ) AS g(ts)
        JOIN {table} t
          ON t.{valid_from_col} <= g.ts
         AND (t.{valid_to_col} IS NULL OR t.{valid_to_col} > g.ts)
        {filter_clause}
        ORDER BY {key_cols}, g.ts
    """)
    params: dict[str, Any] = {
        "start_dt": _to_naive_utc(start),
        "end_dt": _to_naive_utc(end),
        "step_interval": interval,
        **filter_params,
    }
    return sql, params


def _snapshots_sql_mssql(
    table: str,
    keys: list[str],
    quantity_col: str,
    valid_from_col: str,
    valid_to_col: str,
    start: datetime,
    end: datetime,
    step: Step,
    filters: dict[str, Any],
) -> tuple[TextClause, dict[str, Any]]:
    """Buduje zapytanie snapshotów dla dialektu MS SQL Server.

    Siatka czasu generowana rekurencyjnym CTE z ``OPTION (MAXRECURSION 0)``.

    :param table: nazwa tabeli
    :param keys: kolumny klucza biznesowego
    :param quantity_col: kolumna pomiaru
    :param valid_from_col: kolumna początku ważności
    :param valid_to_col: kolumna końca ważności
    :param start: początek siatki czasu
    :param end: koniec siatki czasu (włącznie)
    :param step: krok siatki — ``"hour" | "day" | "week"`` lub ``timedelta``
    :param filters: filtry ``{kolumna: wartość}`` (może być pusty słownik)
    :returns: krotka ``(zapytanie, parametry)`` gotowa dla ``pd.read_sql_query``
    :raises ValueError: gdy ``step`` jest niepoprawny lub lista IN jest pusta
    """
    secs = _step_to_seconds(step)
    key_cols = ", ".join(f"t.{k}" for k in keys)
    filter_clause, filter_params = _build_filter_sql(filters)

    sql = text(f"""
        WITH grid (ts) AS (
            SELECT CAST(:start_dt AS DATETIME2) AS ts
            UNION ALL
            SELECT DATEADD(SECOND, :step_secs, ts) FROM grid
            WHERE DATEADD(SECOND, :step_secs, ts) <= CAST(:end_dt AS DATETIME2)
        )
        SELECT
            {key_cols},
            g.ts AS ts,
            t.{quantity_col} AS {quantity_col}
        FROM grid g
        JOIN {table} t
          ON t.{valid_from_col} <= g.ts
         AND (t.{valid_to_col} IS NULL OR t.{valid_to_col} > g.ts)
        {filter_clause}
        ORDER BY {key_cols}, g.ts
        OPTION (MAXRECURSION 0)
    """)
    params: dict[str, Any] = {
        "start_dt": _to_naive_utc(start),
        "end_dt": _to_naive_utc(end),
        "step_secs": secs,
        **filter_params,
    }
    return sql, params


def _step_to_sqlite_modifier(step: Step) -> str:
    """Zamienia krok siatki na modyfikator funkcji ``datetime()`` SQLite.

    :param step: ``"hour" | "day" | "week"`` lub dodatni ``timedelta``
    :returns: modyfikator, np. ``"+1 day"``
    :raises ValueError: gdy ``step`` jest nieobsługiwany lub ``timedelta`` nie jest dodatni
    """
    if isinstance(step, timedelta):
        secs = int(step.total_seconds())
        if secs <= 0:
            raise ValueError("step (timedelta) musi byc dodatni")
        return f"+{secs} seconds"
    if step == "hour":
        return "+1 hour"
    if step == "day":
        return "+1 day"
    if step == "week":
        return "+7 days"
    raise ValueError(f"Nieobslugiwany step: {step!r}")


def _step_to_postgres_interval(step: Step) -> str:
    """Zamienia krok siatki na literał ``interval`` PostgreSQL.

    :param step: ``"hour" | "day" | "week"`` lub dodatni ``timedelta``
    :returns: literał interwału, np. ``"1 day"``
    :raises ValueError: gdy ``step`` jest nieobsługiwany lub ``timedelta`` nie jest dodatni
    """
    if isinstance(step, timedelta):
        secs = int(step.total_seconds())
        if secs <= 0:
            raise ValueError("step (timedelta) musi byc dodatni")
        return f"{secs} seconds"
    if step == "hour":
        return "1 hour"
    if step == "day":
        return "1 day"
    if step == "week":
        return "7 days"
    raise ValueError(f"Nieobslugiwany step: {step!r}")


def _step_to_seconds(step: Step) -> int:
    """Zamienia krok siatki na liczbę sekund (MS SQL ``DATEADD``).

    :param step: ``"hour" | "day" | "week"`` lub dodatni ``timedelta``
    :returns: długość kroku w sekundach
    :raises ValueError: gdy ``step`` jest nieobsługiwany lub ``timedelta`` nie jest dodatni
    """
    if isinstance(step, timedelta):
        secs = int(step.total_seconds())
        if secs <= 0:
            raise ValueError("step (timedelta) musi byc dodatni")
        return secs
    if step == "hour":
        return 3600
    if step == "day":
        return 86400
    if step == "week":
        return 7 * 86400
    raise ValueError(f"Nieobslugiwany step: {step!r}")


def _to_iso_utc(ts: datetime) -> str:
    """Formatuje znacznik czasu jako tekst UTC ``YYYY-MM-DD HH:MM:SS``.

    :param ts: znacznik czasu (naive traktowany jako UTC)
    :returns: tekstowa reprezentacja w UTC
    """
    return _to_naive_utc(ts).strftime("%Y-%m-%d %H:%M:%S")


def _to_naive_utc(ts: datetime) -> datetime:
    """Konwertuje znacznik czasu do UTC bez informacji o strefie.

    :param ts: znacznik czasu (naive traktowany jako UTC)
    :returns: naive ``datetime`` w UTC
    """
    if ts.tzinfo is not None:
        return ts.astimezone(timezone.utc).replace(tzinfo=None)
    return ts


def _utc_to_local(s: pd.Series) -> pd.Series:
    """Konwertuje serię znaczników czasu z UTC do strefy ``Europe/Warsaw``.

    :param s: seria znaczników czasu w UTC
    :returns: seria tz-aware w strefie :data:`LOCAL_TZ`
    """
    converted = pd.to_datetime(s, utc=True)
    assert isinstance(converted, pd.Series)
    result = converted.dt.tz_convert(LOCAL_TZ)
    assert isinstance(result, pd.Series)
    return result
