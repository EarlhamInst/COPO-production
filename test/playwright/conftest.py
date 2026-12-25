import fcntl
import os
import subprocess
import warnings
from urllib.parse import urlparse

import pytest
import requests

from test.playwright.config.settings import (
    BASE_URL,
    TEST_USER_PASSWORD,
    TEST_USER_USERNAME,
)
from test.playwright.e2e.utils.edp_helpers import using_fake_sapio
from test.playwright.e2e.utils.helpers import (
    dismiss_onboarding_modals,
    dismiss_tour_if_present,
    fill_and_submit_login_form,
    query_django_shell,
    run_django_shell,
)

# pytest-playwright provides `browser` and `context` fixtures out of the box.
# We override `context` here so every test's browser context starts already
# logged in, instead of each test re-driving the login form itself.
STORAGE_STATE_PATH = "test/playwright/.auth_state.json"
RUN_LOCK_PATH = 'test/playwright/.run.lock'

# The emails that were held back during the run, for the summary at its end
HELD_EMAILS = pytest.StashKey()


@pytest.fixture(scope='session', autouse=True)
def _one_run_at_a_time():
    '''
    Make a second run or another pytest-xdist worker (-n), wait for this one.

    The Celery worker can fail when it validates several manifests at once and
    each run uses the same test user and profile titles.
    '''
    with open(RUN_LOCK_PATH, 'w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@pytest.fixture(scope='session', autouse=True)
def no_email(_one_run_at_a_time, pytestconfig):
    '''
    Check that the system does not send the emails that the tests cause and list them.

    The web server and the Celery workers send the emails, not the tests. They
    record those about the test user's profiles instead of sending them. The
    MongoDB collection for this only exists during the run.
    '''
    module = 'from test.playwright.e2e.utils import email_helpers\n'
    workers = query_django_shell(f'{module}result = email_helpers.check_workers()')
    outdated = [name for name, holds_emails in workers.items() if not holds_emails]
    if outdated:
        pytest.exit(
            'No tests were run because these Celery workers would send real '
            f"emails: {', '.join(outdated)}. Restart them so that they "
            'load the current code then, run the tests again.',
            returncode=1,
        )
    if not workers:
        warnings.warn(
            'No Celery worker replied so, it is not known whether they would send '
            'real emails. Check that they are running the current code.'
        )
    query_django_shell(f'{module}result = email_helpers.start_recording()')
    yield
    pytestconfig.stash[HELD_EMAILS] = query_django_shell(
        f'{module}result = email_helpers.stop_recording()'
    )


def pytest_terminal_summary(terminalreporter, config):
    emails = config.stash.get(HELD_EMAILS, None)
    if emails is None:
        return
    count = len(emails)
    terminalreporter.section('emails')
    terminalreporter.write_line(
        f"{count} email{'' if count == 1 else 's'} would have been sent live"
    )
    for email in emails:
        terminalreporter.write_line(
            f"  {email['subject']} -> {', '.join(email['recipients'])}"
        )


@pytest.fixture(scope="session")
def browser_context_args(browser_context_args):
    return {**browser_context_args, "base_url": BASE_URL}


@pytest.fixture(scope="session", autouse=True)
def _use_data_test_attribute(playwright):
    # COPO's templates mark test hooks with data-test="...", not Playwright's
    # own default of data-testid — point get_by_test_id() at the right one.
    playwright.selectors.set_test_id_attribute("data-test")


@pytest.fixture(scope="session")
def storage_state(browser):
    """
    Log in once for the whole test session and persist the resulting cookies
    to disk, so per-test browser contexts can be seeded from this instead of
    each test having to drive the login form and onboarding modals itself.
    """
    context = browser.new_context(base_url=BASE_URL)
    page = context.new_page()

    fill_and_submit_login_form(page, TEST_USER_USERNAME, TEST_USER_PASSWORD)
    page.wait_for_load_state("networkidle")

    page.goto('/copo')
    dismiss_tour_if_present(page)
    dismiss_onboarding_modals(page)

    context.storage_state(path=STORAGE_STATE_PATH)
    context.close()
    return STORAGE_STATE_PATH


@pytest.fixture
def context(new_context, storage_state):
    # Route through pytest-playwright's own `new_context` factory (rather than
    # calling browser.new_context() ourselves) so its artifacts recorder still
    # sees this context — that's what actually drives --tracing/--screenshot/
    # --video, not the CLI flags alone. Its own fixture teardown closes the
    # context and saves the trace; nothing further to do here.
    return new_context(storage_state=storage_state)


@pytest.fixture(scope="session")
def ena_dev_sandbox():
    # Sample manifest validation looks every taxon up on ENA_URL_HOSTNAME
    # (ENA's dev sandbox locally), and sample submission goes there too. When
    # that host is down -- seen 2026-10-20, every /ena/taxonomy and
    # /ena/browser path returned an nginx 404 -- a dependent test can only
    # time out on a disabled "Finish" button, which reads like a COPO bug.
    # Skip with the real reason instead.
    host = os.environ.get("ENA_URL_HOSTNAME") or "www.ebi.ac.uk"
    url = f"https://{host}/ena/taxonomy/rest/tax-id/9606"
    try:
        status = requests.get(url, timeout=30).status_code
    except requests.RequestException as error:
        pytest.skip(f"ENA unreachable ({url}): {error}")
    if status != 200:
        pytest.skip(f"ENA taxonomy lookup is down ({url} returned HTTP {status})")
    return host


@pytest.fixture(scope="session")
def sapio_test_instance():
    # Unlike ENA above, a missing or unreachable Sapio is a setup problem in
    # the local stack rather than a third-party outage, so fail rather than
    # skip.
    #
    # The fake Sapio in MongoDB needs no connection to be checked
    if using_fake_sapio():
        return "fake Sapio"
    if not os.environ.get("SAPIO_API_URL"):
        pytest.fail(
            "SAPIO_API_URL is not set in the Playwright container. Run the suite via "
            "test/playwright/scripts/run_playwright_tests.sh with copo_web running."
        )
    try:
        run_django_shell(
            "from src.apps.ei_edp.utils.lims.sapio.data_manager import Sapio\n"
            "Sapio().dataRecordManager.query_data_records("
            "data_type_name='Project', data_field_name='C_ProjectIdentifier', value_list=['PLAYWRIGHT_PROBE'])\n"
        )
    except subprocess.CalledProcessError as error:
        pytest.fail(
            f"Could not query Sapio at {os.environ['SAPIO_API_URL']}: {error.stderr[-2000:]}"
        )
    return os.environ["SAPIO_API_URL"]


@pytest.fixture(scope='session')
def ena_public_samples(ena_dev_sandbox):
    # BioSample accessions are queried through the ENA's browser API which
    # can be down at times then, report that a valid accession is invalid.
    service = os.environ.get('ENA_BROWSER_SERVICE', '')
    url = f'{service}/xml/SAMEA12907823'
    try:
        status = requests.get(url, timeout=30).status_code
    except requests.RequestException as error:
        pytest.skip(f"ENA's browser API is unreachable ({url}): {error}")
    if status != 200:
        pytest.skip(f"ENA's browser API is down ({url} returned HTTP {status})")


@pytest.fixture(scope='session')
def tolid_test_service():
    # Saving a new manifest and approving samples both register the specimens
    # with the ToLID service, and COPO is set up with Sanger's live one even
    # locally. Never send it made-up specimens.
    url = os.environ.get('PUBLIC_NAME_SERVICE', '')
    if not url or urlparse(url).hostname == 'id.tol.sanger.ac.uk':
        pytest.skip(
            "`PUBLIC_NAME_SERVICE` is unset or is Sanger's live ToLID service. Point "
            'it at a test service so that the tests can run safely'
        )
    return url
