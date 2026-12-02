"""Bezpieczne przechowywanie credentiali baz danych.

Dostępne magazyny: :class:`KeyringStore` (systemowy keyring)
i :class:`EncryptedFileStore` (zaszyfrowany plik). Wybór automatyczny
zapewnia :meth:`CredentialStore.auto`.
"""

from zus_db_utils.credentials.encrypted_file import EncryptedFileStore
from zus_db_utils.credentials.keyring_provider import KeyringStore
from zus_db_utils.credentials.models import Credential
from zus_db_utils.credentials.store import CredentialStore

__all__ = [
    "Credential",
    "CredentialStore",
    "EncryptedFileStore",
    "KeyringStore",
]
