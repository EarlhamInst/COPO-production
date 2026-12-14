"""Pluggable per-user credential resolution for submission repositories.

Public surface:
    get_provider(repo_key)         -> RepositoryCredentialProvider
    resolve(user, repo_key, ...)   -> ResolvedCredentials
    save_user_credentials(...)     -> persist + (optionally) validate a user's own creds
"""

# Importing the concrete providers registers them via @register.
from common.repositories.credentials import ena  # noqa: F401
from common.repositories.credentials.base import (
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
