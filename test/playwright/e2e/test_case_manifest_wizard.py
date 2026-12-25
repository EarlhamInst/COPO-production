''' Test the common fields dropdown menu in the the manifest wizard

To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_manifest_wizard.py
Add `--headed` to run them live i.e. see the tests live.
'''
import pytest
from playwright.sync_api import Page, expect

# {field: another field whose name includes it}
SIMILAR_FIELDS = {
    'DECIMAL_LATITUDE': 'ORIGINAL_DECIMAL_LATITUDE',
    'DECIMAL_LONGITUDE': 'ORIGINAL_DECIMAL_LONGITUDE',
    'GAL': 'GAL_SAMPLE_ID',
    'SPECIMEN_ID': 'SPECIMEN_IDENTITY_RISK',
    'VOUCHER_ID': 'PROXY_VOUCHER_ID',
    'VOUCHER_LINK': 'PROXY_VOUCHER_LINK',
}


@pytest.fixture
def wizard(page: Page):
    page.goto('/manifests/index')
    page.wait_for_load_state('networkidle')
    page.click('#tolSamplesManifestDropdownBtn')
    page.locator('.dropdown.open li a', has_text='(DTOL)').first.click()
    # Choosing a manifest rebuilds its download menu after an AJAX request,
    # so wait for the rebuilt DTOL option or the click lands on the old
    # option while it is replaced
    wizard_option = page.locator(
        '#tolSamplesDownloadOptions .prefilled-template-option[title*="DTOL"]'
    )
    wizard_option.wait_for(state='attached')
    page.click('#tolSamplesDownloadBtn')
    wizard_option.click()
    get_option(page, 'LIFESTAGE').wait_for(state='attached')
    return page


def get_option(page, field):
    return page.locator(f'#commonFields option[value="{field}"]')


def add_common_field(page, field):
    page.select_option('#commonFields', field)
    value = page.locator(f'#{field}_div .commonValueDiv').locator('input, select')
    value.wait_for()
    return value


def test_chosen_values_are_kept_when_a_field_is_added(wizard):
    page = wizard
    genus = add_common_field(page, 'GENUS')
    genus.fill('Arenicola')
    lifestage = add_common_field(page, 'LIFESTAGE')
    lifestage.select_option('ADULT')
    sex = add_common_field(page, 'SEX')
    sex.select_option('MALE')

    expect(genus).to_have_value('Arenicola')
    expect(lifestage).to_have_value('ADULT')
    expect(sex).to_have_value('MALE')
    # The list of fields is ready for the next one to be chosen
    expect(page.locator('#commonFields')).to_have_js_property('selectedIndex', 0)

    page.click('#nextBtn')
    expect(page.locator('#nextBtn')).to_contain_text('Finish')


def test_similarly_named_fields_do_not_affect_each_other(wizard):
    page = wizard
    for field, similar_field in SIMILAR_FIELDS.items():
        add_common_field(page, field)
        expect(get_option(page, field)).to_be_disabled()
        expect(get_option(page, similar_field)).to_be_enabled()

    # Removing a field only makes that field available again
    for field, similar_field in SIMILAR_FIELDS.items():
        add_common_field(page, similar_field)
        page.locator(f'#{field}_div .fa-trash-can').click()
        expect(get_option(page, field)).to_be_enabled()
        expect(get_option(page, similar_field)).to_be_disabled()
