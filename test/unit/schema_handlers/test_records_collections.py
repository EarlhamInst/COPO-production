'''Unit tests for storing each schema's records in its own collection.

The records made from a schema's manifests (e.g. single-cell studies) are
stored in the collection of the records component that the schema registers,
or in `SingleCellCollection` by default. `Singlecell` uses the schema's
collection when the schema is known and searches every schema's collection
when only a study or record ID is known.
'''

from unittest import mock

import pytest
from bson import ObjectId

from common.dal.collections import COMPONENT_COLLECTIONS
from common.schemas.schema_handlers import registry
from common.schemas.schema_handlers.registry import (
    get_all_records_components,
    get_records_component,
    register_schema_classes,
)
from src.apps.copo_core.management.commands import rename_schemas_collection
from src.apps.copo_single_cell_submission.utils import da
from src.apps.copo_single_cell_submission.utils.da import Singlecell

RECORD_ID = ObjectId()


@pytest.fixture
def other_schema():
    # A schema whose records are stored in their own collection
    with mock.patch.dict(registry._SCHEMA_CLASS_MAP), mock.patch.dict(
        registry._RECORDS_COMPONENTS
    ):
        register_schema_classes('RECORDS_SCHEMA', records_component='other_records')
        yield 'RECORDS_SCHEMA'


@pytest.fixture
def collections(other_schema):
    # A collection handle for the default and the other schema's records
    handles = {'singlecell': mock.MagicMock(), 'other_records': mock.MagicMock()}
    for handle in handles.values():
        handle.find_one.return_value = None
    with mock.patch.dict(da.handle_dict, handles):
        yield handles


# --- Registry ---


def test_schemas_store_their_records_in_the_single_cell_collection_by_default():
    assert get_records_component() == 'singlecell'
    assert get_records_component('COPO_SINGLE_CELL') == 'singlecell'
    assert COMPONENT_COLLECTIONS['singlecell'] == 'SingleCellCollection'


def test_a_schema_can_store_its_records_in_its_own_collection(other_schema):
    assert get_records_component(other_schema) == 'other_records'
    assert get_all_records_components()[0] == 'singlecell'
    assert 'other_records' in get_all_records_components()


def test_schemas_of_every_submission_are_stored_in_the_schemas_collection():
    assert COMPONENT_COLLECTIONS['singlecellSchemas'] == 'SchemasCollection'


# --- Records ---


def test_a_schemas_records_are_read_from_its_collection(collections, other_schema):
    assert Singlecell(schema_name=other_schema).get_collection_handle() is (
        collections['other_records']
    )
    assert Singlecell().get_collection_handle() is collections['singlecell']


def test_a_study_is_found_in_whichever_collection_it_is_in(collections, other_schema):
    record = {'_id': RECORD_ID, 'schema_name': other_schema}
    collections['other_records'].find_one.return_value = record

    found = Singlecell.find_record({'study_id': 'S1'}, {'components': 1})

    assert found == record
    # The schema name is always returned to find the record again
    collections['other_records'].find_one.assert_called_once_with(
        {'study_id': 'S1'}, {'components': 1, 'schema_name': 1}
    )
    assert Singlecell.for_record(found).get_collection_handle() is (
        collections['other_records']
    )


def test_a_missing_study_is_not_found(collections):
    assert Singlecell.find_record({'study_id': 'S1'}) is None


def test_studies_are_listed_from_every_collection(collections):
    for name, handle in collections.items():
        handle.find.return_value.sort.return_value = [{'study_id': name}]

    studies = Singlecell.find_records(profile_id='p1', filter_by={'checklist_id': 'C1'})

    assert sorted(study['study_id'] for study in studies) == [
        'other_records',
        'singlecell',
    ]


def test_a_status_is_saved_in_the_collection_that_has_the_record(collections):
    other = collections['other_records']
    other.find_one.side_effect = lambda query, projection=None: (
        {'_id': RECORD_ID, 'profile_id': 'p1'} if query.get('_id') == RECORD_ID else None
    )

    with mock.patch.object(da, 'ThreadLocal'):
        Singlecell().update_component_status(
            id=str(RECORD_ID),
            identifier_value='S1',
            status_column_value={'status': 'processing'},
        )

    other.update_one.assert_called_once()
    collections['singlecell'].update_one.assert_not_called()


# --- Renaming the schemas collection ---


def rename(names, new_count=0, **options):
    database = mock.MagicMock()
    database.list_collection_names.return_value = names
    database.__getitem__.return_value.estimated_document_count.return_value = new_count
    with mock.patch.object(
        rename_schemas_collection.settings, 'MONGO_CLIENT', database, create=True
    ):
        command = rename_schemas_collection.Command()
        command.stdout = mock.MagicMock()
        command.handle(**{'dry_run': False, 'drop_old': False, **options})
    return database


def test_the_old_schemas_collection_is_renamed():
    database = rename(['SingleCellSchemasCollection'])

    database['SingleCellSchemasCollection'].rename.assert_called_once_with(
        'SchemasCollection', dropTarget=True
    )


def test_nothing_is_renamed_without_the_old_collection():
    database = rename(['SchemasCollection'], new_count=3)

    database['SingleCellSchemasCollection'].rename.assert_not_called()


def test_the_old_collection_is_kept_if_the_new_one_has_schemas_unless_told_to_drop_it():
    names = ['SingleCellSchemasCollection', 'SchemasCollection']

    kept = rename(names, new_count=3)
    dropped = rename(names, new_count=3, drop_old=True)

    kept['SingleCellSchemasCollection'].drop.assert_not_called()
    kept['SingleCellSchemasCollection'].rename.assert_not_called()
    dropped['SingleCellSchemasCollection'].drop.assert_called_once()
