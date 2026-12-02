# zus_db_utils

Moduł do zapisu i odczytu zagregowanych danych z pipeline'ów analitycznych.
`AggWriter` dodaje wpisy przez strategie zapisu, a `AggReader` udostępnia
operacje odczytu dla backendów PostgreSQL, MSSQL i SQLite.

## Quick start

```python
from zus_db_utils import AggWriter
from zus_db_utils.credentials import CredentialStore, Credential

# Jednorazowo — zapis credenciala
store = CredentialStore.auto()
store.set("postgres-dwh", Credential(
    username="tomek_etl",
    password="sekret",
    metadata={"host": "dwh.local", "port": 5432, "database": "warehouse"},
))

# Użycie
writer = AggWriter(
    backend="postgres",
    strategy="upsert",
    credential="postgres-dwh",
)
writer.write(
    df_workload,
    table="fct_operator_workload",
    keys=["operator_id", "report_date"],
)
```

## Instalacja

```bash
python -m venv .venv
# Windows:
.venv\Scripts\Activate.ps1
# Linux:
source .venv/bin/activate

pip install -e ".[dev]"
```

## Wymagania systemowe

### Backend MSSQL (tylko jeśli używasz)

Wymaga **Microsoft ODBC Driver 18** zainstalowanego systemowo.

**Windows**: zwykle już jest, jeśli nie — instalator ze strony Microsoft.

**RHEL 8/9** (wymaga root'a, jednorazowo):

```bash
curl https://packages.microsoft.com/config/rhel/9/prod.repo | \
  sudo tee /etc/yum.repos.d/mssql-release.repo
sudo ACCEPT_EULA=Y dnf install -y msodbcsql18 unixODBC-devel
```

**Debian 12** (wymaga root'a, jednorazowo):

```bash
curl -sSL https://packages.microsoft.com/keys/microsoft.asc | \
  sudo gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg
curl -sSL https://packages.microsoft.com/config/debian/12/prod.list | \
  sudo tee /etc/apt/sources.list.d/mssql-release.list
sudo apt-get update
sudo ACCEPT_EULA=Y apt-get install -y msodbcsql18 unixodbc-dev
```

Po instalacji systemowej, `pip install pyodbc` w venv'ie użytkownika działa
bez dodatkowych uprawnień.

## Zarządzanie credentialami

### Windows

Credentials trzymane w **Windows Credential Manager** przez bibliotekę
`keyring`. Działa bez dodatkowej konfiguracji.

### RHEL / Linux bez root'a

Credentials w **szyfrowanym pliku** `~/.zus_db_utils/creds.enc` (Fernet /
AES-128-CBC + HMAC, klucz derivowany z master password przez PBKDF2-HMAC-SHA256,
600_000 iteracji).

Master password podawany interaktywnie (`getpass`) albo przez zmienną
środowiskową:

```bash
export ZUS_DB_UTILS_MASTER_PASSWORD='twoje_master_haslo'
python twoj_skrypt.py
```

Dla cron'a — ustaw zmienną w crontabie albo w osobnym skrypcie wrapper.

### Uwaga o uwierzytelnianiu do MSSQL

Moduł wspiera **wyłącznie SQL Authentication** (user/password) do MSSQL.
Integrated Security / Windows Auth / Kerberos **nie są wspierane** — moduł
musi działać z RHEL, gdzie konfiguracja Kerberos wymaga root'a i zespołu AD.

## Struktura projektu

```
src/zus_db_utils/
├── core.py                  # Fasady AggWriter i AggReader
├── backends/                # Jak się łączyć i fizycznie pisać
│   ├── base.py
│   ├── postgres.py
│   ├── mssql.py
│   └── sqlite.py
├── strategies/              # Logika ładowania
│   ├── incremental_quantity.py
│   └── upsert.py
├── queries/                 # Zapytania odczytu danych
│   └── incremental_quantity.py
├── credentials/             # Bezpieczne przechowywanie haseł
│   ├── base.py
│   ├── factory.py
│   └── providers/
│       ├── keyring_provider.py
│       ├── encrypted_file.py
│       └── environment.py
├── input_adapters.py        # DataFrame | dict | Iterator → normalizacja
├── schema.py
├── config.py
└── exceptions.py

scripts/                      # Skrypty cron (produkcja)
├── daily_sync.py             # Przykładowy skrypt synchronizacji
├── run_daily_sync.sh         # Wrapper bash
├── example_crontab.txt       # Przykładowa konfiguracja crontab
└── README.md                 # Dokumentacja cron

docs/                         # Dokumentacja Sphinx
├── index.rst
├── api/
├── changelog.rst
└── conf.py
```

## Dokumentacja

Dokumentacja Sphinx (w języku polskim) korzysta ze wspólnej formatki ZUS
„Centrum Informatyki” (`docs/_ext/zus_szablon.py`): motyw Furo z kolorystyką
i logo ZUS w HTML oraz strona tytułowa i stopka wg szablonu dokumentu Word
w PDF. Numer wersji jest odczytywany z `__version__` pakietu — nie trzeba go
zmieniać w `docs/conf.py`.

```bash
pip install -e ".[docs]"
cd docs
make html        # HTML → docs/_build/html/index.html (Windows: make.bat html)
make latexpdf    # PDF  → docs/_build/latex/*.pdf (wymaga XeLaTeX, np. TeX Live / MiKTeX)
```

Docstringi piszemy w stylu Sphinx (reST): `:param nazwa:`, `:returns:`,
`:raises Wyjątek:` (typy wynikają z adnotacji). Parametry konstruktora opisuje
docstring klasy.

## Historia zmian (automatyczna)

Wpisy w `docs/changelog.rst` powstają automatycznie z opisów commitów przy
każdym podbiciu wersji (`bump-my-version bump patch|minor|major` lub zadanie
VS Code „Bump: …”). Hook `pre_commit_hooks` uruchamia `tools/changelog.py`,
który przez [git-cliff](https://git-cliff.org) zbiera commity od ostatniego
tagu `v*`, grupuje je i dopisuje sekcję nowej wersji do commita z podbiciem.

Opisy commitów piszemy w konwencji [Conventional Commits](https://www.conventionalcommits.org/pl/):

| Prefiks | Sekcja w historii zmian |
|---|---|
| `feat:` | Nowe funkcje |
| `fix:` | Poprawki błędów |
| `perf:` | Wydajność |
| `refactor:` | Refaktoryzacja |
| `docs:` | Dokumentacja |
| `test:` | Testy |
| `chore:`, `build:`, `ci:`, `style:` | Prace porządkowe |
| `feat!:` / `BREAKING CHANGE:` | oznaczenie **[ZMIANA NIEKOMPATYBILNA]** |

Przykład: `feat(core): AggReader.read_sql — dowolne zapytanie SQL`.
Commity bez prefiksu trafiają do sekcji „Inne zmiany” (lub „Nowe funkcje”,
gdy zaczynają się od „Dodaj”, „Poprawki błędów” — od „Napraw/Popraw”).

- podgląd niewydanych zmian: `python tools/changelog.py --podglad`
  (zadanie VS Code „Historia zmian: podgląd niewydanych zmian”),
- ręczne dopisanie sekcji: `python tools/changelog.py --wersja X.Y.Z`,
- po podbiciu wersji wypchnij także tag: `git push --follow-tags`.
- wymagane narzędzia: `pip install -e ".[dev]"` (bump-my-version, git-cliff).

## Testy

```bash
pytest                              # wszystkie
pytest tests/test_credentials       # tylko credentials
pytest -m "not integration"         # bez testów wymagających dockera
pytest --cov                        # z pokryciem
```

## Linting

```bash
ruff check src tests
ruff format src tests
mypy src
```
