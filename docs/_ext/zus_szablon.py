"""Wspólna formatka dokumentacji Sphinx zgodna z szablonem dokumentu ZUS.

Moduł odwzorowuje szablon Word „Centrum Informatyki” w dwóch formatach
wyjściowych:

* **HTML** (motyw Furo): kolorystyka ZUS, pasek z napisem
  „CENTRUM INFORMATYKI”, logo ZUS i stopka z oznaczeniem komórki.
* **PDF** (LaTeX/XeLaTeX): strona tytułowa z grafiką nagłówka i stopki
  szablonu, tematem, pionem, wersją i autorem oraz stopka stron
  „Centrum Informatyki | www.zus.pl | CI-OHD”.

Wersja dokumentacji jest zawsze pobierana z modułu (atrybut
``__version__`` w ``__init__.py`` pakietu) — bez importowania pakietu,
więc nie są potrzebne jego zależności (pandas, SQLAlchemy itd.).

Użycie w ``conf.py``::

    sys.path.insert(0, os.path.abspath("_ext"))
    import zus_szablon

    zus_szablon.zastosuj(
        globals(),
        pakiet="zus_db_utils",
        temat="Biblioteka zus_db_utils",
    )

.. moduleauthor:: Tomasz Woźniak
"""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path
from typing import Any

#: Autor dokumentacji (strona tytułowa, metadane HTML/PDF).
AUTOR = "Tomasz Woźniak"
#: Nazwa jednostki z nagłówka szablonu.
JEDNOSTKA = "Centrum Informatyki"
#: Dwuwierszowa nazwa pionu ze strony tytułowej szablonu.
PION = ("PION ZASTĘPCY DYREKTORA", "ds. OBSŁUGI HELPDESK")
#: Oznaczenie komórki w prawej części stopki.
OZNACZENIE = "CI-OHD"
#: Adres w środkowej części stopki.
WWW = "www.zus.pl"
#: Wydział autora (strona tytułowa PDF, stopka HTML).
WYDZIAL = "Wydział obsługi helpdesk - 1"
#: Skrót wydziału autora.
WYDZIAL_SKROT = "OHD-1"

#: Paleta barw szablonu (HEX bez ``#``).
KOLORY = {
    "granat": "003E70",  # pas nagłówka/stopki
    "zielen": "009B34",  # pas akcentu, linia stopki
    "szary": "BEC5D0",  # pas pomocniczy
    "tekst": "1F497D",  # tekst strony tytułowej
}

_KATALOG_DOCS = Path(__file__).resolve().parent.parent
_GRAFIKI = ("naglowek.png", "stopka.png", "logo_zus.png")


def wersja_z_modulu(pakiet: str, katalog_src: str | Path = "../src") -> str:
    """Odczytuje ``__version__`` z ``__init__.py`` pakietu bez jego importowania.

    :param pakiet: nazwa pakietu (katalog w ``katalog_src``)
    :param katalog_src: katalog źródeł względem katalogu ``docs``
    :returns: numer wersji, np. ``"0.4.1"``
    :raises LookupError: gdy w ``__init__.py`` brak przypisania ``__version__``
    """
    init = (_KATALOG_DOCS / katalog_src / pakiet / "__init__.py").resolve()
    drzewo = ast.parse(init.read_text(encoding="utf-8"))
    for wezel in drzewo.body:
        if isinstance(wezel, ast.Assign) and any(
            isinstance(cel, ast.Name) and cel.id == "__version__" for cel in wezel.targets
        ):
            return str(ast.literal_eval(wezel.value))
    raise LookupError(f"Brak __version__ w {init}")


def _tex(tekst: str) -> str:
    """Ucieka znaki specjalne LaTeX-a w tekście wstawianym na stronę tytułową.

    :param tekst: dowolny tekst
    :returns: tekst bezpieczny do wstawienia do kodu LaTeX
    """
    zamiany = {
        "\\": r"\textbackslash{}", "&": r"\&", "%": r"\%", "$": r"\$",
        "#": r"\#", "_": r"\_", "{": r"\{", "}": r"\}",
        "~": r"\textasciitilde{}", "^": r"\textasciicircum{}",
    }
    return "".join(zamiany.get(znak, znak) for znak in tekst)


def _preambula_latex() -> str:
    """Buduje preambułę LaTeX: czcionka, kolory i stopka stron wg szablonu.

    :returns: kod LaTeX wstawiany do ``latex_elements['preamble']``
    """
    kolory = "\n".join(
        rf"\definecolor{{zus{nazwa}}}{{HTML}}{{{wartosc}}}" for nazwa, wartosc in KOLORY.items()
    )
    return rf"""
\usepackage{{tikz}}
\usepackage{{fancyhdr}}
{kolory}
% Tahoma (jak w szablonie Word), a gdy niedostępna — DejaVu Sans.
\IfFontExistsTF{{Tahoma}}{{\setmainfont{{Tahoma}}\setsansfont{{Tahoma}}}}%
  {{\setmainfont{{DejaVu Sans}}\setsansfont{{DejaVu Sans}}}}
% Czcionka o stałej szerokości z kompletem znaków ramek (├ ─ └) i polskich liter.
\setmonofont{{DejaVu Sans Mono}}[Scale=0.9]
\renewcommand{{\familydefault}}{{\sfdefault}}
\newcommand{{\zusstopka}}{{%
  \fancyhf{{}}%
  \fancyfoot[L]{{\footnotesize {_tex(JEDNOSTKA)}}}%
  \fancyfoot[C]{{\footnotesize {_tex(WWW)}}}%
  \fancyfoot[R]{{\footnotesize {_tex(OZNACZENIE)} \textbar{{}} str. \thepage}}%
  \renewcommand{{\headrulewidth}}{{0pt}}%
  \renewcommand{{\footrulewidth}}{{0.6pt}}%
  \renewcommand{{\footrule}}{{{{\color{{zuszielen}}\hrule width\headwidth height\footrulewidth}}\vskip 2pt}}%
}}
\makeatletter
\fancypagestyle{{normal}}{{\zusstopka}}
\fancypagestyle{{plain}}{{\zusstopka}}
\makeatother
\sphinxsetup{{TitleColor={{HTML}}{{{KOLORY["tekst"]}}},
  InnerLinkColor={{HTML}}{{{KOLORY["granat"]}}},
  OuterLinkColor={{HTML}}{{{KOLORY["zielen"]}}},
  VerbatimColor={{HTML}}{{F4F6F9}}, VerbatimBorderColor={{HTML}}{{{KOLORY["szary"]}}}}}
"""


def _strona_tytulowa(temat: str, wersja: str, wydzial: str, wydzial_skrot: str) -> str:
    """Buduje stronę tytułową PDF odwzorowującą szablon Word.

    :param temat: temat dokumentu (duży, pogrubiony napis)
    :param wersja: numer wersji z modułu
    :param wydzial: nazwa wydziału autora; pusty tekst pomija wiersz
    :param wydzial_skrot: skrót wydziału dopisywany w nawiasie; pusty — pomijany
    :returns: kod LaTeX wstawiany do ``latex_elements['maketitle']``
    """
    skrot = f" ({wydzial_skrot})" if wydzial_skrot else ""
    wiersz_wydzialu = rf"\\{_tex(wydzial + skrot)}" if wydzial else ""
    return rf"""
\begin{{titlepage}}
\thispagestyle{{empty}}
\begin{{tikzpicture}}[remember picture, overlay]
  \node[anchor=north west, inner sep=0] at (current page.north west)
    {{\includegraphics[width=\paperwidth]{{naglowek.png}}}};
  \node[anchor=north west, text=white, align=left, inner sep=0,
        font=\fontsize{{24}}{{30}}\selectfont]
    at ([xshift=1.25cm, yshift=-1.0cm]current page.north west)
    {{CENTRUM\\INFORMATYKI}};
  \node[anchor=south west, inner sep=0] at (current page.south west)
    {{\includegraphics[width=\paperwidth]{{stopka.png}}}};
  \node[anchor=south west, inner sep=0]
    at ([xshift=13.9cm, yshift=0.9cm]current page.south west)
    {{\includegraphics[width=5.2cm]{{logo_zus.png}}}};
\end{{tikzpicture}}
\vspace*{{4.2cm}}
\begin{{center}}
  \color{{zustekst}}
  {{\fontsize{{36}}{{44}}\selectfont\bfseries {_tex(temat)}\par}}
  \vspace{{2.2cm}}
  {{\fontsize{{24}}{{31}}\selectfont {_tex(PION[0])}\\{_tex(PION[1])}\par}}
  \vspace{{1.2cm}}
  {{\fontsize{{24}}{{31}}\selectfont Wersja {_tex(wersja)}\par}}
  \vspace{{2.4cm}}
  {{\fontsize{{11}}{{15}}\selectfont Opracowanie:\\{_tex(AUTOR)}{wiersz_wydzialu}\par}}
\end{{center}}
\end{{titlepage}}
"""


def zastosuj(
    ns: dict[str, Any],
    *,
    pakiet: str,
    temat: str,
    projekt: str | None = None,
    katalog_src: str = "../src",
    wydzial: str = WYDZIAL,
    wydzial_skrot: str = WYDZIAL_SKROT,
    repozytorium: str | None = None,
) -> None:
    """Ustawia w przestrzeni nazw ``conf.py`` pełną konfigurację wg szablonu.

    Wywołanie nadpisuje m.in. ``project``, ``author``, ``release``,
    ``version``, ``language``, ustawienia HTML (Furo) i LaTeX (XeLaTeX).
    Pozostałe opcje (rozszerzenia, autodoc, intersphinx) ustawia ``conf.py``.

    :param ns: słownik ``globals()`` pliku ``conf.py``
    :param pakiet: nazwa importowa pakietu, z którego czytana jest wersja
    :param temat: temat dokumentu — tytuł strony tytułowej PDF i HTML
    :param projekt: krótka nazwa projektu; domyślnie ``pakiet``
    :param katalog_src: katalog źródeł względem ``docs``
    :param wydzial: wydział autora pokazywany pod nazwiskiem; pusty — pomijany
    :param wydzial_skrot: skrót wydziału (strona tytułowa i stopka HTML)
    :param repozytorium: adres repozytorium GitHub (link „Edytuj” w HTML)
    """
    wersja = wersja_z_modulu(pakiet, katalog_src)
    projekt = projekt or pakiet

    ns.update(
        project=projekt,
        author=AUTOR,
        copyright=f"{date.today().year}, {AUTOR} — {JEDNOSTKA} ZUS",
        release=wersja,
        version=".".join(wersja.split(".")[:2]),
        language="pl",
        show_authors=True,
        today_fmt="%d.%m.%Y",
        templates_path=["_templates"],
        html_theme="furo",
        html_title=f"{temat} — wersja {wersja}",
        html_short_title=projekt,
        html_static_path=["_static"],
        html_css_files=["zus.css"],
        html_last_updated_fmt="%d.%m.%Y",
        html_context={
            "zus_jednostka": JEDNOSTKA,
            "zus_pion": PION,
            "zus_oznaczenie": OZNACZENIE,
            "zus_www": WWW,
            "zus_autor": AUTOR,
            "zus_wydzial": wydzial,
            "zus_wydzial_skrot": wydzial_skrot,
        },
        html_theme_options={
            "light_css_variables": {
                "color-brand-primary": f"#{KOLORY['granat']}",
                "color-brand-content": f"#{KOLORY['granat']}",
                "color-highlight-on-target": "#E3F2E8",
                "font-stack": "Tahoma, Verdana, 'DejaVu Sans', sans-serif",
            },
            "dark_css_variables": {
                "color-brand-primary": "#6FA8DC",
                "color-brand-content": "#6FA8DC",
                "color-highlight-on-target": "#1A2E4A",
            },
            "navigation_with_keys": True,
            **(
                {
                    "source_repository": repozytorium,
                    "source_branch": "main",
                    "source_directory": "docs/",
                }
                if repozytorium
                else {}
            ),
        },
        latex_engine="xelatex",
        # makeindex zamiast xindy — xindy nie jest dostępny w każdej dystrybucji TeX.
        latex_use_xindy=False,
        latex_additional_files=[f"_static/zus/{plik}" for plik in _GRAFIKI],
        latex_documents=[
            ("index", f"{pakiet}.tex", temat, AUTOR, "manual"),
        ],
        latex_elements={
            "papersize": "a4paper",
            "pointsize": "11pt",
            "babel": r"\usepackage{polyglossia}\setmainlanguage{polish}",
            "fontpkg": "",
            "fncychap": "",
            "geometry": r"\usepackage[a4paper,margin=2cm,bottom=2.6cm,footskip=1.1cm]{geometry}",
            "preamble": _preambula_latex(),
            "maketitle": _strona_tytulowa(temat, wersja, wydzial, wydzial_skrot),
            "releasename": "Wersja",
        },
    )
