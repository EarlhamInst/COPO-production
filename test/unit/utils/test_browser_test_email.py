'''Unit tests for holding back the emails that the Playwright tests cause.

To execute these tests, run: $ pytest test/unit/utils/test_browser_test_email.py
'''

from unittest import mock

import pytest
from celery import Celery
from celery.contrib.testing.worker import start_worker
from django.contrib.auth.models import User
from django.test import override_settings

from common.utils import browser_test_email
from src.apps.copo_core.management.commands.create_test_user import DEFAULT_USERNAME

TEST_USER_ID = 7
DEVELOPER_ID = 8


@pytest.fixture(autouse=True)
def users():
    usernames = {TEST_USER_ID: DEFAULT_USERNAME, DEVELOPER_ID: 'developer'}

    def find(pk, username):
        return mock.Mock(exists=lambda: usernames.get(pk) == username)

    with mock.patch.object(User, 'objects') as objects, override_settings(
        IS_TEST_ENVIRONMENT=True
    ):
        objects.filter.side_effect = find
        yield objects


@pytest.fixture(autouse=True)
def collection():
    with mock.patch.object(
        browser_test_email, 'get_collection_ref'
    ) as get_collection_ref:
        yield get_collection_ref.return_value


def hold(profile):
    return browser_test_email.hold_email(profile, 'Subject', ['team@earlham.ac.uk'])


def test_email_about_a_test_profile_is_recorded(collection):
    assert hold({'user_id': TEST_USER_ID}) is True
    collection.insert_one.assert_called_once_with(
        {'subject': 'Subject', 'recipients': ['team@earlham.ac.uk']}
    )


@pytest.mark.parametrize('profile', [{'user_id': DEVELOPER_ID}, {}, None])
def test_any_other_email_is_sent(collection, profile):
    assert hold(profile) is False
    collection.insert_one.assert_not_called()


def test_production_never_holds_an_email(users, collection):
    with override_settings(IS_TEST_ENVIRONMENT=False):
        assert hold({'user_id': TEST_USER_ID}) is False

    users.filter.assert_not_called()
    collection.insert_one.assert_not_called()


# --- Celery workers, checked with a real worker on an in-memory broker ---


@pytest.fixture
def worker():
    app = Celery('test', broker='memory://', backend='cache+memory://')
    app.conf.broker_transport_options = {'polling_interval': 0.01}
    with mock.patch('src.celery.app', app), mock.patch.object(
        browser_test_email, 'WORKER_REPLY_TIMEOUT', 1
    ), start_worker(app, perform_ping_check=False, shutdown_timeout=30):
        yield


def test_worker_with_the_current_code_is_accepted(worker):
    # An empty reply would mean that the worker was not checked at all
    assert list(browser_test_email.check_workers().values()) == [True]


def test_worker_started_with_older_code_is_reported(worker):
    from celery.worker.control import Panel

    with mock.patch.dict(Panel.data):
        del Panel.data['holds_browser_test_emails']
        replies = browser_test_email.check_workers()

    assert list(replies.values()) == [False]
