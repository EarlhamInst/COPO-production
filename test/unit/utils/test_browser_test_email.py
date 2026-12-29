'''Unit tests for holding back the emails that the Playwright tests cause.

To execute these tests, run: $ pytest test/unit/utils/test_browser_test_email.py
'''

from unittest import mock

import pytest
from django.conf import settings
from django.contrib.auth.models import User
from django.test import override_settings

from celery import Celery
from celery.contrib.testing.worker import start_worker
from common.utils import browser_test_email
from src.apps.copo_core.management.commands.create_test_user import DEFAULT_USERNAME
from test.playwright.e2e.utils import email_helpers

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


class FakeDatabase(dict):
    '''Just enough of a MongoDB database, including creating collections on insert.'''

    def __missing__(self, name):
        records = []

        def insert_one(record):
            self.setdefault(name, collection)
            records.append(record)

        collection = mock.Mock(insert_one=insert_one, find=lambda *args: records)
        return collection

    def list_collection_names(self, filter):
        return [name for name in self if name == filter['name']]

    def create_collection(self, name):
        self[name] = self[name]

    def drop_collection(self, name):
        self.pop(name, None)


@pytest.fixture(autouse=True)
def db():
    with override_settings(MONGO_CLIENT=FakeDatabase()):
        yield settings.MONGO_CLIENT


def hold(profile):
    return browser_test_email.hold_email(profile, 'Subject', ['team@earlham.ac.uk'])


def test_email_about_a_test_profile_is_recorded_during_a_run(db):
    email_helpers.start_recording()

    assert hold({'user_id': TEST_USER_ID}) is True
    assert email_helpers.stop_recording() == [
        {'subject': 'Subject', 'recipients': ['team@earlham.ac.uk']}
    ]


def test_nothing_is_left_in_the_database_after_a_run(db):
    email_helpers.start_recording()
    hold({'user_id': TEST_USER_ID})
    email_helpers.stop_recording()

    # A background task can still send an email about a test profile after the run
    assert hold({'user_id': TEST_USER_ID}) is True
    assert not db


def test_a_run_does_not_list_the_emails_of_one_that_crashed():
    email_helpers.start_recording()
    hold({'user_id': TEST_USER_ID})
    email_helpers.start_recording()

    assert email_helpers.stop_recording() == []


@pytest.mark.parametrize('profile', [{'user_id': DEVELOPER_ID}, {}, None])
def test_any_other_email_is_sent(profile):
    email_helpers.start_recording()

    assert hold(profile) is False
    assert email_helpers.stop_recording() == []


def test_production_never_holds_an_email(users):
    with override_settings(IS_TEST_ENVIRONMENT=False):
        assert hold({'user_id': TEST_USER_ID}) is False

    users.filter.assert_not_called()


# --- Celery workers, checked with a real worker on an in-memory broker ---


@pytest.fixture
def worker():
    app = Celery('test', broker='memory://', backend='cache+memory://')
    app.conf.broker_transport_options = {'polling_interval': 0.01}
    with mock.patch('src.celery.app', app), mock.patch.object(
        email_helpers, 'WORKER_REPLY_TIMEOUT', 1
    ), start_worker(app, perform_ping_check=False, shutdown_timeout=30):
        yield


def test_worker_with_the_current_code_is_accepted(worker):
    # An empty reply would mean that the worker was not checked at all
    assert list(email_helpers.check_workers().values()) == [True]


def test_worker_started_with_older_code_is_reported(worker):
    from celery.worker.control import Panel

    with mock.patch.dict(Panel.data):
        del Panel.data['holds_browser_test_emails']
        replies = email_helpers.check_workers()

    assert list(replies.values()) == [False]
