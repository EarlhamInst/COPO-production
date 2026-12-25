'''Unit tests for storing the records made from LIMS manifests in `LimsCollection`.

The EDP schema registers the `lims` records component when the EDP app is
ready, so its records are stored in `LimsCollection` instead of
`SingleCellCollection`. The `migrate_collections` management command
moves the records saved before that to `LimsCollection`.

To execute these tests, run: $ pytest test/unit/ei_edp/test_lims_records_collection.py
'''

from common.dal.collections import COMPONENT_COLLECTIONS
from common.schemas.schema_handlers.registry import (
    get_all_records_components,
    get_records_component,
    get_schemas_with_own_records_component,
)
from src.apps.ei_edp.utils.constants import EDP_SCHEMA_NAME


def test_lims_records_are_stored_in_the_lims_collection():
    assert get_records_component(EDP_SCHEMA_NAME) == 'lims'
    assert COMPONENT_COLLECTIONS['lims'] == 'LimsCollection'
    assert 'lims' in get_all_records_components()


def test_single_cell_records_are_still_stored_in_the_single_cell_collection():
    assert get_records_component('COPO_SINGLE_CELL') == 'singlecell'


def test_lims_records_are_moved_by_the_schema_collections_command():
    # `migrate_collections` moves the records of these schemas
    assert get_schemas_with_own_records_component()[EDP_SCHEMA_NAME] == 'lims'
