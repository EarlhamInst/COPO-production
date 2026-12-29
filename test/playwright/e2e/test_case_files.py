'''
To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_files.py
Add `--headed` to run them live i.e. see the tests live.
'''

import gzip

import pytest
from playwright.sync_api import Page, expect

from test.playwright.config.settings import TEST_USER_USERNAME
from test.playwright.e2e.utils.helpers import (
    delete_data_files,
    delete_profile_by_title,
    dismiss_tour_if_present,
    insert_profile,
)

TITLE = 'Playwright Data File Upload Profile'
DESCRIPTION = 'A description that is at least twenty characters long.'


@pytest.fixture
def profile_id():
    delete_profile_by_title(TITLE)
    profile_id = insert_profile(TITLE, DESCRIPTION, 'biodata', TEST_USER_USERNAME)
    yield profile_id
    delete_data_files(profile_id)
    delete_profile_by_title(TITLE)


def test_upload_data_files_to_standalone_profile(page: Page, profile_id, tmp_path):
    files = []
    for read in (1, 2):
        path = tmp_path / f'playwright_r{read}.fastq.gz'
        path.write_bytes(gzip.compress(f'@read/{read}\nACGT\n+\nIIII\n'.encode()))
        files.append(path)

    page.goto(f'/copo/copo_files/view/{profile_id}/files')
    dismiss_tour_if_present(page)
    page.click('.new-local-file')
    expect(page.locator('#uploadModal')).to_be_visible()
    page.locator('#uploadModal #file').set_input_files(files)

    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Files have been uploaded', timeout=60000
    )
    for path in files:
        expect(page.locator('#files_table tbody')).to_contain_text(path.name)
