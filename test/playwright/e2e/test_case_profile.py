from playwright.sync_api import Page, expect

from test.playwright.e2e.utils.helpers import (
    add_record_to_profile,
    attempt_profile_deletion,
    create_biodata_profile,
    delete_profile,
    delete_profile_by_title,
)

# Both profile titles and descriptions must be at least 20 characters long
TITLE = 'Playwright {profile_type} Profile'
DESCRIPTION = 'A description that is at least twenty characters long.'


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
