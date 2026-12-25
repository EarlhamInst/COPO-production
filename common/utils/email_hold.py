'''Hold back emails while the Playwright tests are running.

The tests drive a COPO that is already running, so the emails that they cause
are sent by the web server and the Celery workers and cannot be blocked from
within pytest. The test run instead saves a hold in MongoDB, which all of those
processes share. While it is active, `CopoEmail` records an email here rather
than sending it and the run lists the recorded emails when it ends.

A hold is only ever checked on test instances (see `IS_TEST_ENVIRONMENT`).
'''

import uuid
from datetime import datetime, timedelta, timezone

from django.conf import settings

from common.dal.mongo_util import get_collection_ref

HOLD_COLLECTION = 'PlaywrightEmailHold'
HELD_EMAILS_COLLECTION = 'PlaywrightHeldEmails'
HOLD_ID = 'hold'

# A run that crashes cannot end its hold so, the hold ends by itself. This has to
# be longer than any test run because emails are sent again once it has passed.
MAX_HOLD = timedelta(hours=12)

# Background tasks can still send emails about a run's records after it ends
HOLD_AFTER_RUN = timedelta(minutes=5)

# Seconds to wait for the Celery workers to reply
WORKER_REPLY_TIMEOUT = 5


def start_email_hold():
    '''Hold back all emails from now on and return the ID of the hold.'''
    run_id = uuid.uuid4().hex
    get_collection_ref(HELD_EMAILS_COLLECTION).delete_many({})
    get_collection_ref(HOLD_COLLECTION).replace_one(
        {'_id': HOLD_ID},
        {'run_id': run_id, 'expires_at': datetime.now(timezone.utc) + MAX_HOLD},
        upsert=True,
    )
    return run_id


def end_email_hold(run_id):
    '''Let emails be sent again shortly and return the ones held back so far.'''
    get_collection_ref(HOLD_COLLECTION).update_one(
        {'_id': HOLD_ID, 'run_id': run_id},
        {'$set': {'expires_at': datetime.now(timezone.utc) + HOLD_AFTER_RUN}},
    )
    return list(
        get_collection_ref(HELD_EMAILS_COLLECTION).find(
            {'run_id': run_id}, {'_id': 0, 'subject': 1, 'recipients': 1}
        )
    )


def get_email_hold():
    '''Return the ID of the active hold or `None` if emails can be sent.'''
    if not settings.IS_TEST_ENVIRONMENT:
        return None
    hold = get_collection_ref(HOLD_COLLECTION).find_one(
        {'_id': HOLD_ID, 'expires_at': {'$gt': datetime.now(timezone.utc)}}
    )
    return hold['run_id'] if hold else None


def hold_email(subject, recipients):
    '''Record an email if emails are on hold. Returns whether it was held back.'''
    run_id = get_email_hold()
    if run_id is None:
        return False
    get_collection_ref(HELD_EMAILS_COLLECTION).insert_one(
        {'run_id': run_id, 'subject': subject, 'recipients': list(recipients)}
    )
    return True


def check_workers(run_id):
    '''Return whether each Celery worker that replied follows the hold, by name.

    A worker that was started before this module existed does not know the
    `email_hold` command (see `src/celery.py`) and replies with an error.
    '''
    from src.celery import app

    replies = app.control.broadcast(
        'email_hold', reply=True, timeout=WORKER_REPLY_TIMEOUT
    )
    return {
        worker: held_run_id == run_id
        for reply in replies or []
        for worker, held_run_id in reply.items()
    }
