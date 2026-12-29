'''
To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_profile.py
Add `--headed` to run them live i.e. see the tests live.
'''

from playwright.sync_api import Page, expect

from test.playwright.config.settings import TEST_USER_USERNAME
from test.playwright.e2e.utils.helpers import (
    add_record_to_profile,
    attempt_profile_deletion,
    create_biodata_profile,
    create_profile,
    delete_profile,
    delete_profile_by_title,
    dismiss_onboarding_modals,
    dismiss_tour_if_present,
    edit_profile_description,
    insert_profile,
)

# Both profile titles and descriptions must be at least 20 characters long
TITLE = 'Playwright {profile_type} Profile'
DESCRIPTION = 'A description that is at least twenty characters long.'
EDITED_DESCRIPTION = 'An edited description that is over twenty characters long.'


def test_create_and_delete_biodata_profile(page: Page):
    create_biodata_profile(page, TITLE.format(profile_type='Biodata'), DESCRIPTION)
    delete_profile(page, TITLE.format(profile_type='Biodata'))


def test_profile_with_records_shows_the_deletion_error_dialog(page: Page):
    '''A profile that has data cannot be deleted.
    In this test, the `DataFileCollection` database collection is
    used as having records to test that deleting its profile
    results in an error.
    '''
    title = TITLE.format(profile_type='Undeletable Biodata')
    create_biodata_profile(page, title, DESCRIPTION)
    try:
        add_record_to_profile(title, 'datafile')
        attempt_profile_deletion(page, title)

        error_dialog = page.locator('.modal.in', has_text='Profile cannot be deleted')
        expect(error_dialog).to_be_visible(timeout=20000)
        expect(error_dialog).to_contain_text('profile cannot be deleted')
        expect(page.get_by_text('Profile deleted!')).to_have_count(0)
        expect(page.locator('.panel-heading', has_text=title)).to_be_visible()
    finally:
        delete_profile_by_title(title)


def test_edit_standalone_profile(page: Page):
    # Biodata is the profile type for standalone projects i.e. those that
    # aren't part of a Tree of Life project. It was formerly known as Genomics.
    title = TITLE.format(profile_type='Standalone Biodata')
    delete_profile_by_title(title)
    try:
        create_biodata_profile(page, title, DESCRIPTION)
        edit_profile_description(page, title, EDITED_DESCRIPTION)

        page.reload()
        panel = page.locator('.copo-records-panel', has_text=title)
        expect(panel.locator('.profile-description')).to_have_text(EDITED_DESCRIPTION)
    finally:
        delete_profile_by_title(title)


def test_genomics_profiles_can_be_edited_and_deleted_but_not_created(page: Page):
    # Genomics is deprecated profile type (ProfileType.is_deprecated) in favour of Biodata.
    # Users can no longer create new genomics profiles but can still work on their existing ones
    title = TITLE.format(profile_type='Genomics')
    delete_profile_by_title(title)
    insert_profile(title, DESCRIPTION, 'genomics', TEST_USER_USERNAME)
    try:
        page.goto('/copo')
        dismiss_tour_if_present(page)
        dismiss_onboarding_modals(page)
        dismiss_tour_if_present(page)

        profile_types = page.locator('#profileType option')
        expect(profile_types.and_(page.locator('[value="biodata"]'))).to_have_count(1)
        expect(profile_types.and_(page.locator('[value="genomics"]'))).to_have_count(0)

        edit_profile_description(page, title, EDITED_DESCRIPTION)
        delete_profile(page, title)
    finally:
        delete_profile_by_title(title)


def test_create_edit_and_delete_erga_profile(page: Page):
    title = TITLE.format(profile_type='ERGA')
    delete_profile_by_title(title)
    try:
        create_profile(
            page,
            'erga',
            title,
            DESCRIPTION,
            select2_options={'associated_type': ['BGE'], 'sequencing_centre': ['EI']},
        )

        panel = page.locator('.copo-records-panel', has_text=title)
        expect(panel).to_have_attribute('data-profile-type', 'erga')
        expect(panel.locator('.associated-type-ul-tag li')).to_have_text(['BGE'])
        expect(panel.locator('.sequencing_centre_ulTag li')).to_have_text(['EI'])

        edit_profile_description(page, title, EDITED_DESCRIPTION)
        delete_profile(page, title)
    finally:
        delete_profile_by_title(title)
