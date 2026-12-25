"""Shared fixtures and guards for the unit test suite.

The fixtures here are autouse: they apply to every unit test without being
asked for, because they enforce properties the whole suite depends on.
"""

import os

import django

# Configure Django before importing anything from common/ or src/. COPO modules
# read settings at import time (common.lookup.resolver needs BASE_DIR), so this
# has to run first, at conftest import, not inside a fixture.
#
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'src.main_config.settings.test')
django.setup()

from unittest import mock  # noqa: E402

import pytest  # noqa: E402

from common.repositories.ena import taxonomy as ena_taxonomy  # noqa: E402


@pytest.fixture(autouse=True)
def no_network():
    """Fail loudly if a unit test tries to reach the network.

    Unit tests must be self-contained. Without this, a test that forgot to
    patch its HTTP client would still pass on a developer machine with an
    internet connection, then fail in CI or hang on a slow ENA/OLS endpoint.
    Patching at the Session level catches requests.get/post and anything built
    on a Session.
    """

    def refuse(*args, **kwargs):
        raise AssertionError(
            'Unit tests must not make network calls. Patch the HTTP client for '
            'this test, or move the test to an integration suite.'
        )

    with mock.patch('requests.sessions.Session.request', refuse):
        yield


@pytest.fixture(autouse=True)
def no_email():
    """Fail loudly if a unit test tries to send an email.

    Without this, a test that forgot to patch the email step would email real
    people wherever COPO's mail login is set. Code that sends emails often
    catches errors so that a failed email does not stop its task. The attempt
    is therefore also recorded and the test fails once it has finished.
    """
    attempts = []

    def refuse(self, host='localhost', port=0, *args, **kwargs):
        attempts.append(f'{host}:{port}')
        raise AssertionError('Unit tests must not send emails')

    with mock.patch('smtplib.SMTP.connect', refuse):
        yield

    assert not attempts, (
        f'This test tried to send an email using {", ".join(attempts)}. Patch the '
        'email step for this test e.g. the `Email` class that the code uses.'
    )


@pytest.fixture(autouse=True)
def silent_validator_logger():
    """Stop validator logging from writing logs/<date>.log into the repo.

    common.repositories.ena.taxonomy instantiates a Logger at module level and calls
    it on its error paths, which creates and appends to a dated log file in
    BASE_DIR. Harmless in the app, but a test suite should not litter the
    working tree.
    """
    with mock.patch.object(ena_taxonomy, 'logger', mock.MagicMock()):
        yield
