'''Hold back the emails that the Playwright tests cause.

The tests drive a COPO that is already running, so the emails that they cause
are sent by the web server and the Celery workers and cannot be blocked from
within pytest. The tests use a COPO user of their own, so emails about a
profile that this user owns are not sent. Emails about anyone else's profile
are always sent, even during a test run.

This is part of the app rather than of the tests because the app has to decide
whether to send an email. The rest is in `test/playwright/e2e/utils/email_helpers.py`.
'''

from django.conf import settings

# Exists only during a test run, which creates it and removes it again
HELD_EMAILS_COLLECTION = 'PlaywrightHeldEmails'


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
    '''Return whether the browser tests caused an email so, it must not be sent.

    It is also recorded if a test run is there to list it.
    '''
    if not is_browser_test_profile(profile):
        return False
    db = settings.MONGO_CLIENT
    # MongoDB would create a missing collection again after the run removed it
    if db.list_collection_names(filter={'name': HELD_EMAILS_COLLECTION}):
        db[HELD_EMAILS_COLLECTION].insert_one(
            {'subject': subject, 'recipients': list(recipients)}
        )
    return True
