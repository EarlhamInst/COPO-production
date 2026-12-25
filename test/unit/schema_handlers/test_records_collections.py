'''Unit tests for storing each schema's records in its own collection.

The records made from a schema's manifests (e.g. single-cell studies) are
stored in the collection of the records component that the schema registers,
or in `SingleCellCollection` by default. `SchemaRecords` uses the schema's
collection when the schema is known and searches every schema's collection
when only a study or record ID is known.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_records_collections.py
'''

from unittest import mock

import pytest
from bson import ObjectId
from django.urls import resolve, reverse

from common.dal import schema_da as da
from common.dal.collections import COMPONENT_COLLECTIONS
from common.dal.schema_da import SchemaRecords
from common.schemas.schema_handlers import registry
from common.schemas.schema_handlers.registry import (
    get_all_records_components,
    get_records_component,
    register_schema_classes,
)
from src.apps.copo_core.management.commands import migrate_collections

RECORD_ID = ObjectId()


@pytest.fixture
def other_schema():
    # A schema whose records are stored in their own collection
    # Only this schema has its own collection, whichever schemas the apps register
    with mock.patch.dict(registry._SCHEMA_CLASS_MAP), mock.patch.dict(
        registry._RECORDS_COMPONENTS, clear=True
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


# -- Registry --


def test_schemas_store_their_records_in_the_single_cell_collection_by_default():
    assert get_records_component() == 'singlecell'
    assert get_records_component('COPO_SINGLE_CELL') == 'singlecell'
    assert COMPONENT_COLLECTIONS['singlecell'] == 'SingleCellCollection'


def test_a_schema_can_store_its_records_in_its_own_collection(other_schema):
    assert get_records_component(other_schema) == 'other_records'
    assert get_all_records_components()[0] == 'singlecell'
    assert 'other_records' in get_all_records_components()


@pytest.mark.parametrize(
    'schema_name, collection',
    [
        ('COPO_IMAGE_REMBI', 'ImageCollection'),
        ('COPO_IMAGE_STX_FISH', 'ImageCollection'),
        ('COPO_READ', 'ReadCollection'),
    ],
)
def test_built_in_schemas_store_their_records_in_their_own_collection(
    schema_name, collection
):
    assert COMPONENT_COLLECTIONS[get_records_component(schema_name)] == collection


def test_schemas_of_every_submission_are_stored_in_the_schemas_collection():
    assert COMPONENT_COLLECTIONS['schemas'] == 'SchemasCollection'


# -- Records --


def test_a_schemas_records_are_read_from_its_collection(collections, other_schema):
    assert SchemaRecords(schema_name=other_schema).get_collection_handle() is (
        collections['other_records']
    )
    assert SchemaRecords().get_collection_handle() is collections['singlecell']


def test_a_study_is_found_in_whichever_collection_it_is_in(collections, other_schema):
    record = {'_id': RECORD_ID, 'schema_name': other_schema}
    collections['other_records'].find_one.return_value = record

    found = SchemaRecords.find_record({'study_id': 'S1'}, {'components': 1})

    assert found == record
    # The schema name is always returned to find the record again
    collections['other_records'].find_one.assert_called_once_with(
        {'study_id': 'S1'}, {'components': 1, 'schema_name': 1}
    )
    assert SchemaRecords.for_record(found).get_collection_handle() is (
        collections['other_records']
    )


def test_a_missing_study_is_not_found(collections):
    assert SchemaRecords.find_record({'study_id': 'S1'}) is None


def test_studies_are_listed_from_every_collection(collections):
    for name, handle in collections.items():
        handle.find.return_value.sort.return_value = [{'study_id': name}]

    studies = SchemaRecords.find_records(
        profile_id='p1', filter_by={'checklist_id': 'C1'}
    )

    assert sorted(study['study_id'] for study in studies) == [
        'other_records',
        'singlecell',
    ]


def test_a_status_is_saved_in_the_collection_that_has_the_record(collections):
    other = collections['other_records']
    other.find_one.side_effect = lambda query, projection=None: (
        {'_id': RECORD_ID, 'profile_id': 'p1'}
        if query.get('_id') == RECORD_ID
        else None
    )

    with mock.patch.object(da, 'ThreadLocal'):
        SchemaRecords().update_component_status(
            id=str(RECORD_ID),
            identifier_value='S1',
            status_column_value={'status': 'processing'},
        )

    other.update_one.assert_called_once()
    collections['singlecell'].update_one.assert_not_called()


# -- Component pages --


def test_a_schema_based_components_page_url_names_the_component():
    url = reverse(
        'copo_schema_submission:copo_schema_component',
        kwargs={'ui_component': 'rembi', 'profile_id': 'abc123'},
    )

    assert url == '/copo/schemas/rembi/abc123/'
    assert resolve(url).kwargs == {'ui_component': 'rembi', 'profile_id': 'abc123'}


def test_the_older_page_url_with_the_schema_name_still_works():
    match = resolve('/copo/schemas/view/abc123/COPO_IMAGE_REMBI/rembi')

    assert match.view_name == 'copo_schema_submission:copo_schema'


# -- Moving schemas and records into their collections --


def migrate(names, new_count=0, records=(), **options):
    # A database whose collections are made once per name
    collections = {}

    def collection(name):
        if name not in collections:
            collections[name] = mock.MagicMock(name=name)
            collections[name].estimated_document_count.return_value = new_count
            collections[name].find.return_value = []
        return collections[name]

    database = mock.MagicMock()
    database.list_collection_names.return_value = names
    database.__getitem__.side_effect = collection
    collection('SingleCellCollection').find.side_effect = lambda query: [
        record for record in records if record['schema_name'] == query['schema_name']
    ]
    with mock.patch.object(
        migrate_collections.settings, 'MONGO_CLIENT', database, create=True
    ):
        command = migrate_collections.Command()
        command.stdout = mock.MagicMock()
        command.handle(**{'dry_run': False, 'drop_old': False, **options})
    return collection


def test_the_old_schemas_collection_is_renamed():
    collection = migrate(['SingleCellSchemasCollection'])

    collection('SingleCellSchemasCollection').rename.assert_called_once_with(
        'SchemasCollection', dropTarget=True
    )


def test_nothing_is_renamed_without_the_old_collection():
    collection = migrate(['SchemasCollection'], new_count=3)

    collection('SingleCellSchemasCollection').rename.assert_not_called()


def test_the_old_collection_is_kept_if_the_new_one_has_schemas_unless_told_to_drop_it():
    names = ['SingleCellSchemasCollection', 'SchemasCollection']

    kept = migrate(names, new_count=3)
    dropped = migrate(names, new_count=3, drop_old=True)

    kept('SingleCellSchemasCollection').drop.assert_not_called()
    kept('SingleCellSchemasCollection').rename.assert_not_called()
    dropped('SingleCellSchemasCollection').drop.assert_called_once()


def test_records_are_moved_to_their_schemas_collection():
    image = {'_id': ObjectId(), 'schema_name': 'COPO_IMAGE_REMBI'}
    single_cell = {'_id': ObjectId(), 'schema_name': 'COPO_SINGLE_CELL'}

    collection = migrate([], records=[image, single_cell])

    collection('ImageCollection').replace_one.assert_called_once_with(
        {'_id': image['_id']}, image, upsert=True
    )
    collection('SingleCellCollection').delete_one.assert_called_once_with(
        {'_id': image['_id']}
    )


def test_a_dry_run_changes_nothing():
    image = {'_id': ObjectId(), 'schema_name': 'COPO_IMAGE_REMBI'}

    collection = migrate(['SingleCellSchemasCollection'], records=[image], dry_run=True)

    collection('SingleCellSchemasCollection').rename.assert_not_called()
    collection('ImageCollection').replace_one.assert_not_called()
    collection('SingleCellCollection').delete_one.assert_not_called()


# -- Moving the records of renamed collections --


def migrate_renamed(names, old_records, copied=None, **options):
    # `copied` is how many of the old records the new collection then has
    collections = {}

    def collection(name):
        if name not in collections:
            collections[name] = mock.MagicMock(name=name)
            collections[name].find.return_value = old_records.get(name, [])
            collections[name].count_documents.side_effect = lambda query: (
                len(query['_id']['$in']) if copied is None else copied
            )
        return collections[name]

    database = mock.MagicMock()
    database.list_collection_names.return_value = names
    database.__getitem__.side_effect = collection
    command = migrate_collections.Command()
    command.stdout, command.stderr = mock.MagicMock(), mock.MagicMock()
    command.prefix = '[dry run] ' if options.get('dry_run') else ''
    command.move_renamed_collections(database, {'dry_run': False, **options})
    return collection


def test_renamed_collections_move_into_the_collections_their_components_use():
    assert {
        old: migrate_collections.COMPONENT_COLLECTIONS[component]
        for old, component in migrate_collections.RENAMED_COLLECTIONS.items()
    } == {
        'SeqAnnotationCollection': 'AnnotationCollection',
        'TagSequenceCollection': 'BarcodeCollection',
    }


def test_records_are_copied_then_the_old_collection_is_dropped():
    records = [{'_id': 1, 'name': 'a'}, {'_id': 2, 'name': 'b'}]

    collection = migrate_renamed(
        ['TagSequenceCollection', 'BarcodeCollection'],
        {'TagSequenceCollection': records},
    )

    collection('BarcodeCollection').replace_one.assert_has_calls(
        [
            mock.call({'_id': 1}, records[0], upsert=True),
            mock.call({'_id': 2}, records[1], upsert=True),
        ]
    )
    collection('TagSequenceCollection').drop.assert_called_once()
    # The other renamed collection does not exist, so nothing happens to it
    collection('SeqAnnotationCollection').drop.assert_not_called()


def test_the_old_collection_is_kept_if_not_every_record_was_copied():
    collection = migrate_renamed(
        ['SeqAnnotationCollection'],
        {'SeqAnnotationCollection': [{'_id': 1}, {'_id': 2}]},
        copied=1,
    )

    collection('SeqAnnotationCollection').drop.assert_not_called()


def test_a_dry_run_copies_and_drops_nothing():
    collection = migrate_renamed(
        ['TagSequenceCollection'],
        {'TagSequenceCollection': [{'_id': 1}]},
        dry_run=True,
    )

    collection('BarcodeCollection').replace_one.assert_not_called()
    collection('TagSequenceCollection').drop.assert_not_called()


def test_an_empty_old_collection_is_dropped():
    collection = migrate_renamed(['TagSequenceCollection'], {})

    collection('TagSequenceCollection').drop.assert_called_once()
