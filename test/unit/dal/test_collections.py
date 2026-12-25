'''Unit tests for `common/dal/collections.py` which lists 
MongoDB database collections

`handle_dict` must have a handle for each component in
`COMPONENT_COLLECTIONS` and `DAComponent` must find its
respective collection there.

Each collection in `COMPONENT_COLLECTIONS` must be either 
cleaned up on test environments (local, demo and dev) or 
deliberately kept there.

To execute these tests, run: $ pytest test/unit/dal/test_collections.py
'''

from common.dal import collections
from common.dal.collections import (
    COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS,
    COMPONENT_COLLECTIONS,
    TEST_ENVIRONMENT_CLEANUP_COLLECTIONS,
    handle_dict,
)
from common.dal.copo_base_da import DAComponent


def test_every_component_has_a_collection_handle():
    assert set(handle_dict) == set(COMPONENT_COLLECTIONS)
    for component, collection_name in COMPONENT_COLLECTIONS.items():
        assert handle_dict[component].name == collection_name


def test_components_that_share_the_sample_collection():
    for component in ['sample', 'accessions', 'read']:
        assert COMPONENT_COLLECTIONS[component] == 'SampleCollection'


def test_dacomponent_gets_its_collection_from_handle_dict():
    assert (
        DAComponent(component='schemas').get_collection_handle()
        is handle_dict['schemas']
    )


def test_unknown_component_has_no_collection_handle():
    assert DAComponent(component='not_a_component').get_collection_handle() is None


def test_copo_base_da_uses_the_shared_handle_dict():
    from common.dal import copo_base_da

    assert copo_base_da.handle_dict is collections.handle_dict


# -- Clean-up on test environments --

CLEANED_UP = [entry[0] for entry in TEST_ENVIRONMENT_CLEANUP_COLLECTIONS]


def test_every_collection_is_cleaned_up_or_kept_on_test_environments():
    unclassified = sorted(
        set(COMPONENT_COLLECTIONS.values())
        - set(CLEANED_UP)
        - COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS
    )

    assert not unclassified, (
        f'{", ".join(unclassified)} must be added to either '
        'TEST_ENVIRONMENT_CLEANUP_COLLECTIONS, with the date field that '
        'decides when its records are deleted, or '
        'COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS in common/dal/collections.py'
    )


def test_no_collection_is_both_cleaned_up_and_kept():
    assert not set(CLEANED_UP) & COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS


def test_cleaned_up_and_kept_collections_are_real_collections():
    known = set(COMPONENT_COLLECTIONS.values())

    assert set(CLEANED_UP) <= known
    assert COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS <= known


def test_each_collection_is_cleaned_up_once():
    assert len(CLEANED_UP) == len(set(CLEANED_UP))


def test_cleanup_entries_name_a_date_field_and_optional_profile_field():
    for entry in TEST_ENVIRONMENT_CLEANUP_COLLECTIONS:
        assert len(entry) in (2, 3), entry
        assert all(isinstance(field, str) and field for field in entry), entry
