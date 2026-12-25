# Unit tests for calls that pass a record to the shared schema functions by name.
#
# To execute these tests, run: $ pytest test/unit/schema_submission/test_schema_record_calls.py
from unittest import mock

import pandas as pd
import pytest

from common.dal.schema_da import Schemas
from src.apps.copo_schema_submission.utils import copo_schema

PROFILE_ID = 'profile1'
STUDY_ID = 'STUDY001'
SCHEMA_NAME = 'COPO_SINGLE_CELL'


@pytest.fixture
def record():
    study = {
        'study_id': STUDY_ID,
        'status_ena': 'accepted',
        'accession_ena': 'PRJEB1',
        'status_zenodo': 'accepted',
        'accession_zenodo': '123',
    }
    return {
        '_id': 'record1',
        'profile_id': PROFILE_ID,
        'study_id': STUDY_ID,
        'schema_name': SCHEMA_NAME,
        'checklist_id': 'chk',
        'components': {
            'study': [study],
            'sample': [{'sample_id': 's1', 'study_id': STUDY_ID}],
            'library': [{'library_id': 'l1', 'sample_id': 's1'}],
            'read': [
                {
                    'read_id': 'r1',
                    'library_id': 'l1',
                    'study_id': STUDY_ID,
                    'accession_ena': 'ERR1',
                }
            ],
        },
    }


@pytest.mark.parametrize(
    'repository, module, function',
    [
        ('ena', copo_schema.ena_submission, 'release_study'),
        ('zenodo', copo_schema.zenodo_submission, 'publish_zendo'),
    ],
)
def test_publishing_passes_the_record(record, repository, module, function):
    with mock.patch.object(copo_schema, 'SchemaRecords') as records, mock.patch.object(
        module, function, autospec=True
    ) as publish:
        records.find_record.return_value = record
        publish.return_value = {'status': 'success'}

        result = copo_schema.publish_schema_record(
            PROFILE_ID, STUDY_ID, SCHEMA_NAME, repository=repository
        )

    assert result == {'status': 'success'}
    assert publish.call_args.kwargs['schema_record'] is record


def test_accessions_of_components_without_a_sample_id_use_their_parents(record):
    with_parent = pd.DataFrame([{'read_id': 'r1', 'sample_id': 's1'}])
    with mock.patch.object(copo_schema, 'SchemaRecords') as records, mock.patch.object(
        copo_schema, 'Schemas'
    ) as schemas, mock.patch.object(
        copo_schema.ena_submission,
        'merge_parent_component',
        autospec=True,
        return_value=with_parent,
    ) as merge:
        records.find_record.return_value = record
        schemas.return_value.get_submission_repository.return_value = (
            pd.DataFrame.from_dict({'read': {'ena': 'read'}}, orient='index')
        )
        schemas.return_value.get_key_map.return_value = (
            {'study': 'study_id', 'sample': 'sample_id', 'read': 'read_id'},
            {
                'read': [
                    {'referenced_component': 'study', 'foreign_key': 'study_id'},
                    {'referenced_component': 'library', 'foreign_key': 'library_id'},
                ]
            },
        )

        accessions = copo_schema.get_accession(PROFILE_ID, STUDY_ID)

    assert merge.call_args.kwargs['schema_record'] is record
    assert [row['sample_id'] for row in accessions] == ['s1']
    assert 'ERR1' in accessions[0].values()


def test_submission_repository_is_none_without_a_schema():
    # Skip DAComponent.__init__, which connects to MongoDB
    assert Schemas.__new__(Schemas).get_submission_repository() is None
