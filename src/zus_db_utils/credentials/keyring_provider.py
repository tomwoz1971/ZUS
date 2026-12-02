"""Stor credentiali oparty o systemowy ``keyring`` (Windows Credential Manager)."""

from __future__ import annotations

import json
from typing import Any

import keyring
from keyring.backend import KeyringBackend

from zus_db_utils.credentials.models import Credential
from zus_db_utils.credentials.store import CredentialStore
from zus_db_utils.exceptions import CredentialNotFoundError

SERVICE_NAME = "zus_db_utils"
INDEX_KEY = "__zus_db_utils_index__"


class KeyringStore(CredentialStore):
    """Stor credentiali oparty o ``keyring`` (Windows Credential Manager).

    Kazdy credential trzymany jako pojedynczy wpis w ``keyring`` pod
    serwisem ``zus_db_utils``; lista nazw wpisow trzymana w osobnym
    wpisie indeksowym (``keyring`` nie udostepnia listowania natywnie).

    :param service: nazwa serwisu w keyring; domyslnie ``zus_db_utils``
    :param backend: opcjonalna instancja ``KeyringBackend``; gdy podana,
        operacje ida bezposrednio przez nia, omijajac globalne
        ``keyring._load_plugins()`` (przydatne, gdy plugin discovery
        wybucha — np. bug ``unhashable type: 'list'`` w starym
        ``importlib_metadata``)
    """

    def __init__(
        self,
        service: str = SERVICE_NAME,
        *,
        backend: KeyringBackend | None = None,
    ) -> None:
        """Inicjalizuje stor; parametry opisano w docstringu klasy."""
        self._service = service
        self._backend = backend

    def get(self, name: str) -> Credential:
        """Pobiera credential o podanej nazwie.

        :param name: nazwa wpisu
        :returns: odczytany credential
        :raises CredentialNotFoundError: gdy brak wpisu
        """
        if name == INDEX_KEY:
            raise CredentialNotFoundError(f"Brak credentiala o nazwie {name!r}")
        raw = self._get_password(name)
        if raw is None:
            raise CredentialNotFoundError(f"Brak credentiala o nazwie {name!r}")
        payload: dict[str, Any] = json.loads(raw)
        return Credential(**payload)

    def set(self, name: str, credential: Credential) -> None:
        """Zapisuje credential pod podaną nazwą (nadpisuje istniejący wpis).

        :param name: nazwa wpisu
        :param credential: zapisywany credential
        :raises ValueError: gdy ``name`` jest zarezerwowaną nazwą indeksu
        """
        if name == INDEX_KEY:
            raise ValueError(f"{name!r} to nazwa zarezerwowana")
        payload = json.dumps(
            {
                "username": credential.username,
                "password": credential.password.get_secret_value(),
                "metadata": credential.metadata,
            }
        )
        self._set_password(name, payload)
        names = self._load_index()
        if name not in names:
            names.append(name)
            self._save_index(names)

    def delete(self, name: str) -> None:
        """Usuwa credential o podanej nazwie.

        :param name: nazwa wpisu
        :raises CredentialNotFoundError: gdy brak wpisu
        """
        if self._get_password(name) is None:
            raise CredentialNotFoundError(f"Brak credentiala o nazwie {name!r}")
        self._delete_password(name)
        names = self._load_index()
        if name in names:
            names.remove(name)
            self._save_index(names)

    def list_entries(self) -> list[str]:
        """Zwraca posortowaną listę nazw credentiali w storze.

        :returns: nazwy wpisów (pusta lista, gdy stor jest pusty)
        """
        return sorted(self._load_index())

    def _load_index(self) -> list[str]:
        """Wczytuje listę nazw wpisów z wpisu indeksowego.

        :returns: nazwy wpisów
        """
        raw = self._get_password(INDEX_KEY)
        if raw is None:
            return []
        loaded: list[str] = json.loads(raw)
        return loaded

    def _save_index(self, names: list[str]) -> None:
        """Zapisuje listę nazw wpisów do wpisu indeksowego.

        :param names: nazwy wpisów
        """
        self._set_password(INDEX_KEY, json.dumps(names))

    def _get_password(self, name: str) -> str | None:
        """Odczytuje surową wartość wpisu z keyringa.

        :param name: nazwa wpisu
        :returns: wartość wpisu lub ``None``, gdy brak
        """
        if self._backend is not None:
            return self._backend.get_password(self._service, name)
        return keyring.get_password(self._service, name)

    def _set_password(self, name: str, value: str) -> None:
        """Zapisuje surową wartość wpisu w keyringu.

        :param name: nazwa wpisu
        :param value: zapisywana wartość
        """
        if self._backend is not None:
            self._backend.set_password(self._service, name, value)
        else:
            keyring.set_password(self._service, name, value)

    def _delete_password(self, name: str) -> None:
        """Usuwa wpis z keyringa.

        :param name: nazwa wpisu
        """
        if self._backend is not None:
            self._backend.delete_password(self._service, name)
        else:
            keyring.delete_password(self._service, name)
