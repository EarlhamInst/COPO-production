"""Pluggable per-user credential resolution for submission repositories.

Public surface:
    get_provider(repo_key)         -> RepositoryCredentialProvider
    resolve(user, repo_key, ...)   -> ResolvedCredentials
    save_user_credentials(...)     -> persist + (optionally) validate a user's own creds
"""

from common.repositories.base.credentials import (
    CredentialField,
    CredentialResolutionError,
    RepositoryCredentialProvider,
    ResolvedCredentials,
    all_providers,
    get_provider,
    load_user_credentials,
    resolve,
    resolve_for_submission,
    save_user_credentials,
)

# Importing the concrete providers registers them via @register.
from common.repositories.ena import credentials as _ena_credentials  # noqa: E402,F401

__all__ = [
    "CredentialField",
    "RepositoryCredentialProvider",
    "ResolvedCredentials",
    "CredentialResolutionError",
    "get_provider",
    "all_providers",
    "resolve",
    "resolve_for_submission",
    "save_user_credentials",
    "load_user_credentials",
]
