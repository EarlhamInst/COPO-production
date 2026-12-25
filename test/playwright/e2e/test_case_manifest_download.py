'''
Test that a page can still receive live alert messages after 
a blank manifest is downloaded from it.

The result of an upload is sent to the page through a web socket. 
Pages used to close it in `beforeunload` which runs when a file is 
downloaded but they now  use `pagehide` instead.

To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_manifest_download.py
Add `--headed` to run them live i.e. see the tests live.
'''

import pytest
from playwright.sync_api import Page

from test.playwright.config.settings import TEST_USER_USERNAME
from test.playwright.e2e.utils.helpers import (
    delete_profile_by_title,
    dismiss_tour_if_present,
    insert_profile,
)

TITLE = 'Playwright manifest downloads'
DESCRIPTION = 'A description that is at least twenty characters long.'


@pytest.fixture
def make_profile():
    delete_profile_by_title(TITLE)
    yield lambda profile_type: insert_profile(
        TITLE, DESCRIPTION, profile_type, TEST_USER_USERNAME
    )
    delete_profile_by_title(TITLE)


@pytest.mark.parametrize(
    'profile_type, url',
    [
        ('genomics', '/copo/schemas/stx_fish/{}/'),
        ('genomics', '/copo/copo_sample/view/general/{}/general_sample'),
        ('erga', '/copo/copo_read/view/{}/read'),
        ('erga', '/copo/copo_taggedseq/view/{}/taggedseq'),
    ],
    ids=['schemas', 'samples', 'reads', 'barcodes'],
)
def test_page_stays_connected_after_a_download(
    page: Page, make_profile, profile_type, url
):
    connections = []
    page.on('websocket', connections.append)
    page.goto(url.format(make_profile(profile_type)))
    page.wait_for_load_state('networkidle')
    dismiss_tour_if_present(page)
    connected = [c for c in connections if not c.is_closed()]
    assert connected

    with page.expect_download():
        page.locator('.download-blank-manifest-template').first.click()
    page.wait_for_timeout(1000)

    assert not [c.url for c in connected if c.is_closed()]
