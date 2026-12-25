'''Hold back the emails that the Playwright tests cause.

The tests drive a COPO that is already running, so the emails that they cause
are sent by the web server and the Celery workers and cannot be blocked from
within pytest. The tests use a COPO user of their own, so an email about a
profile that this user owns is recorded in MongoDB instead of being sent. The
test run lists the recorded emails when it ends.

Emails about anyone else's profile are always sent, even during a test run.
'''

from django.conf import settings

from common.dal.mongo_util import get_collection_ref

HELD_EMAILS_COLLECTION = 'PlaywrightHeldEmails'

# Seconds to wait for the Celery workers to reply
WORKER_REPLY_TIMEOUT = 5


def is_browser_test_profile(profile):
    '''Return whether a profile belongs to the user that the browser tests use.'''
    if not settings.IS_TEST_ENVIRONMENT or not profile or not profile.get('user_id'):
        return False

    # Imported here because `common` is also imported before Django's apps are ready
    from django.contrib.auth.models import User

    from src.apps.copo_core.management.commands.create_test_user import (
        DEFAULT_USERNAME,
    )

    return User.objects.filter(
        pk=profile['user_id'], username=DEFAULT_USERNAME
    ).exists()


def hold_email(profile, subject, recipients):
    '''Record an email if the browser tests caused it. Returns whether they did.'''
    if not is_browser_test_profile(profile):
        return False
    get_collection_ref(HELD_EMAILS_COLLECTION).insert_one(
        {'subject': subject, 'recipients': list(recipients)}
    )
    return True


def clear_held_emails():
    get_collection_ref(HELD_EMAILS_COLLECTION).delete_many({})


def get_held_emails():
    return list(get_collection_ref(HELD_EMAILS_COLLECTION).find({}, {'_id': 0}))


def check_workers():
    '''Return whether each Celery worker that replied holds these emails, by name.

    A worker keeps running the code that it was started with. One that was
    started before this module existed does not know the command (see
    `src/celery.py`) and replies with an error.
    '''
    from src.celery import app

    replies = app.control.broadcast(
        'holds_browser_test_emails', reply=True, timeout=WORKER_REPLY_TIMEOUT
    )
    return {
        worker: answer is True
        for reply in replies or []
        for worker, answer in reply.items()
    }
