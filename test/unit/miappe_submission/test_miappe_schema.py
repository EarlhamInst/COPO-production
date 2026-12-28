'''Unit tests for the MIAPPE (plant phenotyping) schema.

They load the schema spreadsheet and sample checklist set in `data.py`, while
these are local files, to check that the shared schema pages can use them.

To execute these tests, run: $ pytest test/unit/miappe_submission
'''

import os
from io import BytesIO
from unittest import mock

import openpyxl
import pandas as pd
import pytest
from django.conf import settings

from common.dal.collections import COMPONENT_COLLECTIONS
from common.dal.schema_da import Schemas
from common.repositories.ena.checklists import EnaChecklistHandler
from common.schemas.schema_handlers.registry import (
    SchemaClassType,
    get_records_component,
    get_schema_class,
)
from src.apps.copo_miappe_submission.utils import miappe_schema_classes
from src.apps.copo_miappe_submission.utils.miappe_schema_classes import (
    MiappeSchemaHandler,
)

SCHEMA_URL = settings.COPO_SCHEMA_URL['COPO_MIAPPE']['url']
CHECKLISTS = ['version_miappe_base', 'version_miappe_bumblebee']

pytestmark = pytest.mark.skipif(
    SCHEMA_URL.startswith('http'), reason='The MIAPPE schema is not a local file'
)


@pytest.fixture(scope='module')
def schema():
    path = os.path.join(settings.BASE_DIR, SCHEMA_URL)
    return MiappeSchemaHandler()._parse_schemas('COPO_MIAPPE', pd.ExcelFile(path))


@pytest.fixture
def samples():
    with mock.patch.object(miappe_schema_classes, 'Sample') as sample:
        sample.return_value.execute_query.return_value = [
            {'name': 'S2', 'obsUnitId': 'plot2'},
            {'name': 'S1'},
            {'name': 'S3', 'obsUnitId': 'plot2'},
            {'name': ''},
        ]
        yield sample


def write_manifest(schema, checklist_id, **kwargs):
    manifest = BytesIO()
    MiappeSchemaHandler().write_manifest(
        schema, checklist_id=checklist_id, file_path=manifest, **kwargs
    )
    return openpyxl.load_workbook(manifest)


def get_dropdown(workbook, sheet, label):
    headers = [cell.value for cell in workbook[sheet][1]]
    column = openpyxl.utils.get_column_letter(headers.index(label) + 1)
    return [
        rule.formula1
        for rule in workbook[sheet].data_validations.dataValidation
        if str(rule.sqref).startswith(f'{column}5')
    ]


# -- Registration --


def test_miappe_uses_its_own_handler_and_the_shared_spreadsheet_class():
    assert get_schema_class('COPO_MIAPPE', SchemaClassType.HANDLER) is (
        MiappeSchemaHandler
    )
    assert get_schema_class('COPO_MIAPPE', SchemaClassType.SPREADSHEET) is (
        get_schema_class('COPO_SINGLE_CELL', SchemaClassType.SPREADSHEET)
    )


def test_studies_are_stored_in_their_own_collection():
    component = get_records_component('COPO_MIAPPE')
    assert COMPONENT_COLLECTIONS[component] == 'MiappeCollection'


def test_miappe_stays_out_of_the_api():
    assert settings.COPO_SCHEMA_URL['COPO_MIAPPE']['in_api'] is False


# -- Zenodo --


def test_studies_are_only_submitted_to_zenodo(schema):
    repositories = Schemas().get_submission_repository(schemas=schema).to_dict('index')
    assert repositories == {'study': {'zenodo': 'study'}}


@pytest.mark.parametrize('checklist_id', CHECKLISTS)
def test_data_files_are_sent_to_zenodo(schema, checklist_id):
    record = {'components': {'data_file': [{'file_name': 'plot.csv'}]}}
    schemas = Schemas().get_schema(schemas=schema['schemas'], target_id=checklist_id)

    def get_files(repository):
        return list(Schemas().get_all_files(record, schemas, repository=repository))

    assert get_files('zenodo') == ['plot.csv']
    assert get_files('ena') == []


# -- Manifests --


@pytest.mark.parametrize('checklist_id', CHECKLISTS)
def test_data_file_key_offers_the_submitted_samples(schema, samples, checklist_id):
    workbook = write_manifest(schema, checklist_id, profile_id='p1')

    # The observation unit ID or else the sample's name, each listed once
    assert get_dropdown(workbook, 'data_file', 'Data File Key') == ['"S1,plot2"']
    query = samples.return_value.execute_query.call_args.args[0]
    assert query['profile_id'] == 'p1'
    assert query['biosampleAccession'] == {'$exists': True}


def test_blank_manifests_for_every_profile_do_not_look_up_samples(schema, samples):
    workbook = write_manifest(schema, CHECKLISTS[0])

    assert get_dropdown(workbook, 'data_file', 'Data File Key') == []
    samples.assert_not_called()


def test_a_studys_manifest_is_filled_with_its_records(schema, samples):
    record = {
        'profile_id': 'p1',
        'components': {'study': [{'study_id': 'ST1', 'studyTitle': 'Drought'}]},
    }
    workbook = write_manifest(schema, CHECKLISTS[0], schema_record=record)

    assert [cell.value for cell in workbook['study'][5]][:2] == ['ST1', 'Drought']
    assert get_dropdown(workbook, 'data_file', 'Data File Key') == ['"S1,plot2"']


# -- Sample checklist --


def test_the_sample_checklist_has_the_observation_unit():
    url = next(u for u in settings.COPO_SAMPLE_CHECKLIST_URL if 'miappe' in u)
    if url.startswith('http'):
        pytest.skip('The MIAPPE sample checklist is not a local file')
    handler = EnaChecklistHandler()
    xml = handler._load_checklist_local(os.path.join(settings.BASE_DIR, url))

    checklists = handler._parse_checklist(xml)

    assert [checklist['primary_id'] for checklist in checklists] == ['COPO_MIAPPE']
    assert 'obsUnitId' in checklists[0]['fields']
