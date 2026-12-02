"""Automatyczne tworzenie wpisów w ``docs/changelog.rst`` z historii commitów.

Skrypt generuje sekcję nowej wersji narzędziem `git-cliff
<https://git-cliff.org>`_ (konfiguracja ``[tool.git-cliff]`` w
``pyproject.toml``) i wstawia ją przed najnowszą istniejącą sekcją wersji.

Uruchamiany jest automatycznie przez ``bump-my-version`` jako
``pre_commit_hooks`` — numer nowej wersji odczytywany jest wtedy ze zmiennej
środowiskowej ``BVHOOK_NEW_VERSION``, a zaktualizowany plik dodawany do
commita z podbiciem wersji.

Zakres commitów: od ostatniego tagu ``v*`` do ``HEAD``. Gdy w repozytorium nie
ma jeszcze tagów, początkiem jest ostatni commit zmieniający
``current_version`` w ``pyproject.toml``.

Przykłady::

    python tools/changelog.py --podglad          # podgląd niewydanych zmian
    python tools/changelog.py --wersja 1.2.0     # ręczne dopisanie sekcji
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

#: Katalog główny repozytorium (rodzic katalogu ``tools``).
KATALOG = Path(__file__).resolve().parent.parent
#: Plik historii zmian włączany do dokumentacji Sphinx.
PLIK = KATALOG / "docs" / "changelog.rst"
#: Tytuł tworzony, gdy plik historii zmian jeszcze nie istnieje.
TYTUL = "Historia zmian\n==============\n"


def _git(*argumenty: str) -> str:
    """Wykonuje polecenie ``git`` w katalogu repozytorium.

    :param argumenty: argumenty polecenia ``git``
    :returns: standardowe wyjście bez końcowych białych znaków; pusty tekst,
        gdy polecenie zakończyło się błędem
    """
    wynik = subprocess.run(
        ["git", *argumenty], cwd=KATALOG, capture_output=True, text=True, encoding="utf-8"
    )
    return wynik.stdout.strip() if wynik.returncode == 0 else ""


def poczatek_zakresu() -> str:
    """Wyznacza commit, od którego liczone są zmiany nowej wersji.

    :returns: nazwa ostatniego tagu ``v*``, a gdy go brak — skrót commita,
        który ostatnio zmienił ``current_version``; pusty tekst oznacza całą
        historię
    """
    tag = _git("describe", "--tags", "--abbrev=0", "--match", "v*")
    if tag:
        return tag
    return _git("log", "-1", "--format=%H", "-G", "^current_version = ", "--", "pyproject.toml")


def _git_cliff() -> list[str]:
    """Zwraca polecenie uruchamiające ``git-cliff``.

    :returns: lista argumentów — plik wykonywalny z ``PATH`` albo moduł
        uruchamiany bieżącym interpreterem
    :raises SystemExit: gdy ``git-cliff`` nie jest zainstalowany
    """
    if shutil.which("git-cliff"):
        return ["git-cliff"]
    skrypt = Path(sys.executable).parent / ("git-cliff.exe" if os.name == "nt" else "git-cliff")
    if skrypt.exists():
        return [str(skrypt)]
    raise SystemExit('Brak narzędzia git-cliff — zainstaluj: pip install -e ".[dev]"')


def generuj_sekcje(wersja: str | None) -> str:
    """Generuje tekst RST sekcji wersji z commitów od :func:`poczatek_zakresu`.

    :param wersja: numer nowej wersji (bez prefiksu ``v``); ``None`` —
        sekcja „Niewydane”
    :returns: sekcja w formacie reStructuredText zakończona pustym wierszem
    :raises SystemExit: gdy ``git-cliff`` zakończy się błędem
    """
    poczatek = poczatek_zakresu()
    polecenie = [*_git_cliff(), "--config", str(KATALOG / "pyproject.toml"), "--strip", "all"]
    if wersja:
        polecenie += ["--tag", f"v{wersja}"]
    polecenie.append(f"{poczatek}..HEAD" if poczatek else "--unreleased")
    wynik = subprocess.run(
        polecenie, cwd=KATALOG, capture_output=True, text=True, encoding="utf-8"
    )
    if wynik.returncode != 0:
        raise SystemExit(f"git-cliff zakończył się błędem:\n{wynik.stderr}")
    tekst = wynik.stdout.strip()
    if not tekst:
        naglowek = wersja or "Niewydane"
        tekst = f"{naglowek}\n{'-' * len(naglowek)}\n\n* Brak zmian od poprzedniej wersji."
    return tekst + "\n"


def wstaw_sekcje(sekcja: str, wersja: str) -> None:
    """Wstawia sekcję na początek historii zmian (przed najnowszą wersją).

    :param sekcja: tekst RST nowej sekcji
    :param wersja: numer wersji — służy do wykrycia, czy sekcja już istnieje
    :raises SystemExit: gdy plik zawiera już sekcję tej wersji
    """
    tresc = PLIK.read_text(encoding="utf-8") if PLIK.exists() else TYTUL
    if re.search(rf"^{re.escape(wersja)} \(", tresc, flags=re.MULTILINE):
        raise SystemExit(f"{PLIK.name} zawiera już sekcję wersji {wersja}.")
    # Nowa sekcja trafia przed pierwszą istniejącą sekcję wersji (nagłówek
    # podkreślony „---”), czyli pod tytułem i ewentualnym wstępem.
    dopasowanie = re.search(r"^[^\n]+\n-{3,}\n", tresc, flags=re.MULTILINE)
    if dopasowanie:
        tresc = tresc[: dopasowanie.start()] + sekcja + "\n" + tresc[dopasowanie.start() :]
    else:
        tresc = tresc.rstrip() + "\n\n" + sekcja
    PLIK.write_text(tresc.rstrip() + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    """Punkt wejścia skryptu.

    :param argv: argumenty wiersza poleceń; ``None`` — ``sys.argv``
    :returns: kod wyjścia procesu (``0`` — sukces)
    """
    parser = argparse.ArgumentParser(description="Aktualizacja docs/changelog.rst z commitów.")
    parser.add_argument("--podglad", action="store_true", help="tylko wypisz niewydane zmiany")
    parser.add_argument("--wersja", help="numer wersji (domyślnie BVHOOK_NEW_VERSION)")
    argumenty = parser.parse_args(argv)

    if argumenty.podglad:
        sys.stdout.write(generuj_sekcje(None))
        return 0

    wersja = argumenty.wersja or os.environ.get("BVHOOK_NEW_VERSION")
    if not wersja:
        parser.error("podaj --wersja lub uruchom przez bump-my-version")
    wstaw_sekcje(generuj_sekcje(wersja), wersja)
    # Wewnątrz hooka bump-my-version plik musi trafić do commita z nową wersją.
    if os.environ.get("BVHOOK_NEW_VERSION"):
        _git("add", str(PLIK.relative_to(KATALOG)))
    print(f"Zaktualizowano {PLIK.relative_to(KATALOG)} — wersja {wersja}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
