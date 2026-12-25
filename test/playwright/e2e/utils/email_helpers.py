'''Record the emails that COPO holds back during a test run.

These functions need Django so, `conftest.py` runs them in COPO's shell. See
`common/utils/browser_test_email.py` for how COPO holds the emails back.
'''

from django.conf import settings

from common.utils.browser_test_email import HELD_EMAILS_COLLECTION

# Seconds to wait for the Celery workers to reply
WORKER_REPLY_TIMEOUT = 5


def start_recording():
    # A run that crashed may have left its collection behind
    settings.MONGO_CLIENT.drop_collection(HELD_EMAILS_COLLECTION)
    settings.MONGO_CLIENT.create_collection(HELD_EMAILS_COLLECTION)


def stop_recording():
    '''Remove the collection and return the emails that were in it.'''
    emails = list(settings.MONGO_CLIENT[HELD_EMAILS_COLLECTION].find({}, {'_id': 0}))
    settings.MONGO_CLIENT.drop_collection(HELD_EMAILS_COLLECTION)
    return emails


def check_workers():
    '''Return whether each Celery worker that replied holds these emails, by name.

    A worker keeps running the code that it was started with. One that was
    started with older code does not know the command (see `src/celery.py`) and
    replies with an error.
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
