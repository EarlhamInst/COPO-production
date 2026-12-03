'''Unit tests for deleting a profile in the UI

Profiles can only be deleted if no MongoDB collection has
records that reference it like samples, data files,
submissions, barcoding data etc..

Records in `COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION` relate
to reference data, logs and temporary queues. They will not
prevent profiles from being deleted if they have records in them.

HTTP status 200 results in the `Profile deleted!` alert message.
HTTP status 405 results in the `Profile cannot be deleted` error dialog.

The tests in this file are based on each database collection in
`handle_dict` so a collection added there later is tested without
changing this test file.

To execute these tests, run: $ pytest test/unit/dal/test_profile_deletion.py
'''

from unittest import mock

import pytest
from django.test import RequestFactory

from common.dal import profile_da
from common.dal.collections import handle_dict
from common.dal.profile_da import COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION, Profile
from src.apps.copo_profile import views

PROFILE_ID = '64b7f0c2a1b2c3d4e5f60718'

ALL_COLLECTIONS = sorted(handle_dict)
BLOCKING_COLLECTIONS = sorted(
    set(handle_dict) - COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION
)
NOT_BLOCKING_COLLECTIONS = sorted(COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION)

# These database collections will always hold profiles' data
# and should always block profile deletion,
# As such, they should never be added to `COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION`.
PROFILE_DATA_COLLECTIONS = [
    'accessions',
    'assembly',
    'datafile',
    'enaFileTransfer',
    'read',
    'sample',
    'seqannotation',
    'singlecell',
    'source',
    'submission',
    'taggedseq',
]


@pytest.fixture
def mongo():
    # Fake each database collection in `handle_dict`.
    # No collection would have records until a test adds them.
    collections_with_records = set()

    def fake_collection(name):
        collection = mock.MagicMock(name=name)
        collection.count_documents.side_effect = lambda condition, **kwargs: (
            int(
                name in collections_with_records
                and condition == {'profile_id': PROFILE_ID}
            )
        )
        return collection

    fake_handle_dict = {name: fake_collection(name) for name in handle_dict}
    profile_collection = mock.MagicMock(name='profile')
    with mock.patch.object(
        profile_da, 'handle_dict', fake_handle_dict
    ), mock.patch.object(
        Profile, 'get_collection_handle', return_value=profile_collection
    ), mock.patch.object(
        Profile, 'get_record', return_value={'_id': PROFILE_ID, 'type': 'biodata'}
    ), mock.patch.object(
        profile_da, 'ProfileType'
    ) as profile_type:
        # No post-delete action, as for every profile type but EDP
        profile_type.objects.filter.return_value.first.return_value = None
        yield collections_with_records, profile_collection


def test_collections_not_blocking_deletion_all_exist():
    # Catch typos which would otherwise make a database collection block profile deletion
    assert COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION <= set(handle_dict)


@pytest.mark.parametrize('collection', PROFILE_DATA_COLLECTIONS)
def test_profile_data_collections_block_deletion(collection):
    assert collection in handle_dict
    assert collection not in COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION


def test_profile_without_records_is_deleted(mongo):
    _, profile_collection = mongo

    assert Profile().get_collections_blocking_profile_deletion(PROFILE_ID) == []
    assert Profile().validate_and_delete(PROFILE_ID)['status'] == 'success'
    profile_collection.delete_one.assert_called_once()


@pytest.mark.parametrize('collection', BLOCKING_COLLECTIONS)
def test_records_in_a_blocking_collection_stop_deletion(mongo, collection):
    collections_with_records, profile_collection = mongo
    collections_with_records.add(collection)

    assert Profile().get_collections_blocking_profile_deletion(PROFILE_ID) == [
        collection
    ]
    assert Profile().validate_and_delete(PROFILE_ID)['status'] == 'error'
    profile_collection.delete_one.assert_not_called()


@pytest.mark.parametrize('collection', NOT_BLOCKING_COLLECTIONS)
def test_records_in_a_not_blocking_collection_do_not_stop_deletion(mongo, collection):
    collections_with_records, profile_collection = mongo
    collections_with_records.add(collection)

    assert Profile().validate_and_delete(PROFILE_ID)['status'] == 'success'
    profile_collection.delete_one.assert_called_once()


def test_profile_with_records_everywhere_is_not_deleted(mongo):
    collections_with_records, profile_collection = mongo
    collections_with_records.update(ALL_COLLECTIONS)

    assert (
        sorted(Profile().get_collections_blocking_profile_deletion(PROFILE_ID))
        == BLOCKING_COLLECTIONS
    )
    assert Profile().validate_and_delete(PROFILE_ID)['status'] == 'error'
    profile_collection.delete_one.assert_not_called()


def test_records_for_another_profile_do_not_stop_deletion(mongo):
    collections_with_records, profile_collection = mongo
    collections_with_records.update(ALL_COLLECTIONS)  # All for PROFILE_ID

    assert (
        Profile().validate_and_delete('64b7f0c2a1b2c3d4e5f60799')['status'] == 'success'
    )
    profile_collection.delete_one.assert_called_once()


def post_delete(target_id):
    request = RequestFactory().post(
        '/copo/copo_profile/delete', {'target_id': target_id}
    )
    request.user = mock.MagicMock(is_authenticated=True)
    return views.delete_profile(request)


def test_deleted_profile_gets_200_so_the_page_shows_profile_deleted(mongo):
    response = post_delete(PROFILE_ID)

    assert response.status_code == 200


@pytest.mark.parametrize(
    'collection', ['submission', 'sample', 'datafile', 'taggedseq', 'assembly']
)
def test_profile_with_records_gets_405_so_the_page_shows_the_error_dialog(
    mongo, collection
):
    collections_with_records, _ = mongo
    collections_with_records.add(collection)

    response = post_delete(PROFILE_ID)

    assert response.status_code == 405
    assert PROFILE_ID in response.content.decode()


def test_missing_profile_id_gets_405(mongo):
    assert post_delete('').status_code == 405
