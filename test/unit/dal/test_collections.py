'''Unit tests for `common/dal/collections.py` which lists MongoDB
database collections.

`handle_dict` must have a handle for every component in 
`COMPONENT_COLLECTIONS` and `DAComponent` must find its 
respective collection there.
'''

from common.dal import collections
from common.dal.collections import COMPONENT_COLLECTIONS, handle_dict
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
        DAComponent(component='singlecellSchemas').get_collection_handle()
        is handle_dict['singlecellSchemas']
    )


def test_unknown_component_has_no_collection_handle():
    assert DAComponent(component='not_a_component').get_collection_handle() is None


def test_copo_base_da_uses_the_shared_handle_dict():
    from common.dal import copo_base_da

    assert copo_base_da.handle_dict is collections.handle_dict
