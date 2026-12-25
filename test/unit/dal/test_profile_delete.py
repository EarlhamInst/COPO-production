'''Unit tests for the feedback from deleting a profile.

A profile type's post-delete action can clean up after a deleted profile
(e.g. remove what it created in another service). When that fails, the
profile has already been deleted so, the action's warning reaches the page
rather than "Profile deleted!".

To execute these tests, run: $ pytest test/unit/dal/test_profile_delete.py
'''

from unittest import mock

import pytest
from bson import ObjectId

from common.dal import profile_da
from common.dal.profile_da import Profile

PROFILE_ID = str(ObjectId())
CLEAN_UP_WARNING = {
    'status': 'warning',
    'message': 'Profile has been deleted but it failed to be removed from the LIMS.',
}


@pytest.fixture
def delete():
    # Profile.validate_and_delete with the database and profile types stubbed
    # out, for a profile whose type's post-delete action returns `post_delete`
    with mock.patch.object(profile_da, 'handle_dict') as handle_dict, mock.patch.object(
        profile_da, 'ProfileType'
    ) as profile_type, mock.patch.object(
        profile_da, 'get_class'
    ) as get_class, mock.patch.object(
        Profile, 'get_record', return_value={'_id': PROFILE_ID, 'type': 'lims_type'}
    ), mock.patch.object(
        Profile, 'get_collection_handle'
    ) as collection:
        profile_type.objects.filter.return_value.first.return_value.post_delete_action = (
            'src.apps.lims_app.utils.post_delete_profile'
        )

        def run(references=0, post_delete=None):
            blocking = mock.MagicMock(name='datafile')
            blocking.count_documents.return_value = references
            handle_dict.items.return_value = [('datafile', blocking)]
            get_class.return_value.post_delete_profile.return_value = post_delete
            return Profile().validate_and_delete(PROFILE_ID), collection.return_value

        yield run


def test_deleted(delete):
    result, collection = delete(post_delete={'status': 'success'})

    assert result == {'status': 'success', 'message': 'Profile deleted!'}
    collection.delete_one.assert_called_once()


def test_a_clean_up_warning_reaches_the_page(delete):
    result, collection = delete(post_delete=CLEAN_UP_WARNING)

    assert result == CLEAN_UP_WARNING
    collection.delete_one.assert_called_once()


def test_profile_with_samples_or_manifests_is_not_deleted(delete):
    result, collection = delete(references=1)

    assert result['status'] == 'error'
    collection.delete_one.assert_not_called()


def test_person_records_are_deleted_with_the_profile(delete):
    # A `person` record is created for each profile so it goes with it
    delete(post_delete={'status': 'success'})

    profile_da.handle_dict['person'].delete_many.assert_called_once_with(
        {'profile_id': PROFILE_ID}
    )
