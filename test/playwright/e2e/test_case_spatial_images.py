'''
Test that Spatial Transcriptomics image (STX-FISH) manifests
can be downloaded, amended and uploaded again.

These manifests have one long dropdown list (i.e. one column) 
in their hidden `data_values` worksheet.

To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_spatial_images.py
Add `--headed` to run them live i.e. see the tests live.
'''

import openpyxl
import pytest
from playwright.sync_api import Page, expect

from test.playwright.config.settings import TEST_USER_USERNAME
from test.playwright.e2e.utils.helpers import (
    delete_data_files,
    delete_profile_by_title,
    dismiss_tour_if_present,
    insert_profile,
    upload_manifest,
)

TITLE = 'Playwright spatial images'
DESCRIPTION = 'A description that is at least twenty characters long.'
STUDY_ID = 'STUDY001'
EXAMPLE_ROW = 3
FIRST_DATA_ROW = 5


@pytest.fixture
def profile_id():
    delete_profile_by_title(TITLE)
    profile_id = insert_profile(TITLE, DESCRIPTION, 'genomics', TEST_USER_USERNAME)
    yield profile_id
    delete_profile_by_title(TITLE)
    delete_data_files(profile_id)


def open_checklist(page, profile_id, checklist_id):
    page.goto(f'/copo/schemas/stx_fish/{profile_id}/')
    page.wait_for_load_state('networkidle')
    dismiss_tour_if_present(page)
    page.select_option('#checklist_id', checklist_id)
    page.wait_for_load_state('networkidle')


def complete_manifest(path):
    # Use the example values of each worksheet as its data
    workbook = openpyxl.load_workbook(path)
    assert workbook['data_values'].max_column == 1
    for sheet in workbook:
        if sheet.sheet_state != 'visible':
            continue
        for example in sheet[EXAMPLE_ROW]:
            sheet.cell(FIRST_DATA_ROW, example.column).value = example.value
    workbook.save(path)


# The example sample is looked up on ENA
@pytest.mark.parametrize(
    'checklist_id',
    ['version_dwc_stx_fish', 'version_mixs_stx_fish', 'version_tol_stx_fish'],
)
def test_downloaded_manifest_can_be_completed_and_uploaded(
    page: Page, ena_public_samples, profile_id, tmp_path, checklist_id
):
    open_checklist(page, profile_id, checklist_id)
    with page.expect_download() as download:
        page.locator('.download-blank-manifest-template').first.click()
    manifest = tmp_path / 'spatial_manifest.xlsx'
    download.value.save_as(manifest)
    complete_manifest(manifest)

    # The page is not loaded again. The result of the upload is only shown if the
    # download did not close the page's connection
    page.locator('button[class*="spreadsheet-template"]:visible').first.click()
    page.wait_for_load_state('networkidle')
    page.wait_for_timeout(1000)
    upload_manifest(page, str(manifest))

    expect(page.locator('#save_schema_records_button')).to_be_enabled(timeout=60000)
    page.click('#save_schema_records_button')
    expect(
        page.locator('table[id$="_table_study"] tbody tr', has_text=STUDY_ID)
    ).to_have_count(1, timeout=30000)
