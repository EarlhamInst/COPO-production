'''Unit tests for holding back emails while the Playwright tests are running.

To execute these tests, run: $ pytest test/unit/utils/test_email_hold.py
'''

from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest
from celery import Celery
from celery.contrib.testing.worker import start_worker
from django.test import override_settings

from common.utils import email_hold


class FakeCollection:
    '''The few MongoDB operations that `email_hold` needs, kept in memory.'''

    def __init__(self):
        self.records = []

    def _matches(self, record, query):
        return all(
            (
                record.get(field) > value['$gt']
                if isinstance(value, dict)
                else record.get(field) == value
            )
            for field, value in query.items()
        )

    def find(self, query, projection=None):
        fields = [f for f, shown in (projection or {}).items() if shown]
        return [
            {field: r[field] for field in fields} if fields else r
            for r in self.records
            if self._matches(r, query)
        ]

    def find_one(self, query):
        return next(iter(self.find(query)), None)

    def insert_one(self, record):
        self.records.append(record)

    def delete_many(self, query):
        self.records = [r for r in self.records if not self._matches(r, query)]

    def replace_one(self, query, record, upsert):
        self.delete_many(query)
        self.insert_one({**query, **record})

    def update_one(self, query, update):
        for record in self.find(query):
            record.update(update['$set'])


@pytest.fixture(autouse=True)
def collections():
    collections = {
        email_hold.HOLD_COLLECTION: FakeCollection(),
        email_hold.HELD_EMAILS_COLLECTION: FakeCollection(),
    }
    with mock.patch.object(
        email_hold, 'get_collection_ref', collections.get
    ), override_settings(IS_TEST_ENVIRONMENT=True):
        yield collections


def set_expiry(collections, expires_at):
    collections[email_hold.HOLD_COLLECTION].records[0]['expires_at'] = expires_at


def test_emails_are_sent_when_there_is_no_hold():
    assert email_hold.hold_email('Subject', ['team@earlham.ac.uk']) is False


def test_emails_are_recorded_during_a_hold():
    run_id = email_hold.start_email_hold()

    assert email_hold.hold_email('Subject', ['team@earlham.ac.uk']) is True
    assert email_hold.end_email_hold(run_id) == [
        {'subject': 'Subject', 'recipients': ['team@earlham.ac.uk']}
    ]


def test_late_emails_are_still_held_just_after_a_run_ends(collections):
    run_id = email_hold.start_email_hold()
    email_hold.end_email_hold(run_id)

    assert email_hold.hold_email('Late', ['team@earlham.ac.uk']) is True
    hold = collections[email_hold.HOLD_COLLECTION].records[0]
    assert hold['expires_at'] <= datetime.now(timezone.utc) + email_hold.HOLD_AFTER_RUN


def test_a_hold_that_was_never_ended_expires(collections):
    email_hold.start_email_hold()
    set_expiry(collections, datetime.now(timezone.utc) - timedelta(seconds=1))

    assert email_hold.hold_email('Subject', ['team@earlham.ac.uk']) is False


def test_a_new_run_does_not_list_the_emails_of_the_previous_one():
    email_hold.start_email_hold()
    email_hold.hold_email('Previous run', ['team@earlham.ac.uk'])

    assert email_hold.end_email_hold(email_hold.start_email_hold()) == []


def test_production_ignores_a_hold():
    email_hold.start_email_hold()

    with override_settings(IS_TEST_ENVIRONMENT=False), mock.patch.object(
        email_hold, 'get_collection_ref'
    ) as get_collection_ref:
        assert email_hold.hold_email('Subject', ['team@earlham.ac.uk']) is False

    get_collection_ref.assert_not_called()


# --- Celery workers, checked with a real worker on an in-memory broker ---


@pytest.fixture
def worker():
    app = Celery('test', broker='memory://', backend='cache+memory://')
    app.conf.broker_transport_options = {'polling_interval': 0.01}
    with mock.patch('src.celery.app', app), mock.patch.object(
        email_hold, 'WORKER_REPLY_TIMEOUT', 1
    ), start_worker(
        app, perform_ping_check=False, shutdown_timeout=30
    ):
        yield


def test_worker_that_follows_the_hold_is_accepted(worker):
    replies = email_hold.check_workers(email_hold.start_email_hold())

    # An empty reply would mean that the worker was not checked at all
    assert list(replies.values()) == [True]


def test_worker_started_with_older_code_is_reported(worker):
    from celery.worker.control import Panel

    run_id = email_hold.start_email_hold()
    with mock.patch.dict(Panel.data):
        del Panel.data['email_hold']
        replies = email_hold.check_workers(run_id)

    assert list(replies.values()) == [False]
