'''Unit tests that take a MIAPPE manifest through the shared schema code.

The manifest is generated, filled in, uploaded, validated and then listed in
the page's table, with the database replaced by mocks.

To execute these tests, run: $ pytest test/unit/miappe_submission
'''

import copy
import os
from io import BytesIO
from unittest import mock

import openpyxl
import pandas as pd
import pytest
from django.conf import settings
from django.test import override_settings

from common.dal import schema_da
from common.schemas.schema_handlers import base
from common.schemas.schema_handlers.registry import SchemaClassType, get_schema_class
from src.apps.copo_miappe_submission.utils import miappe_schema_classes
from src.apps.copo_miappe_submission.utils.miappe_schema_classes import (
    MiappeSchemaHandler,
)
from src.apps.copo_schema_submission.utils import copo_schema
from src.apps.copo_schema_submission.utils.validator import schema_validators

SCHEMA_URL = settings.COPO_SCHEMA_URL['COPO_MIAPPE']['url']
CHECKLIST = 'version_miappe_base'

pytestmark = pytest.mark.skipif(
    SCHEMA_URL.startswith('http'), reason='The MIAPPE schema is not a local file'
)


@pytest.fixture
def schema():
    path = os.path.join(settings.BASE_DIR, SCHEMA_URL)
    definition = MiappeSchemaHandler()._parse_schemas('COPO_MIAPPE', pd.ExcelFile(path))
    handle = mock.MagicMock()
    # Callers change the schema that they are given
    handle.find_one.side_effect = lambda *args, **kwargs: copy.deepcopy(definition)
    sample = mock.MagicMock()
    sample.return_value.execute_query.return_value = [{'name': 'plot1'}]
    with mock.patch.dict(schema_da.handle_dict, {'schemas': handle}), mock.patch.object(
        miappe_schema_classes, 'Sample', sample
    ), mock.patch.object(base, 'notify_schema_status') as notify, mock.patch.object(
        schema_validators, 'Profile'
    ) as profile, mock.patch.object(
        schema_validators, 'Sample'
    ):
        profile.return_value.get_record.return_value = {'type': 'biodata'}
        definition['notify'] = notify
        yield definition


def example_rows(schema):
    # One row for each worksheet, with a value in every field
    rows = {}
    for component, fields in schema['schemas'].items():
        rows[component] = row = {}
        for field in fields:
            name = field['term_name']
            if field['term_type'] == 'enum':
                row[name] = schema['enums'][name][0]
            else:
                row[name] = {
                    'study_id': 'ST1',
                    'file_id': 'FILE001',
                    'file_name': 'plot.csv',
                    'dataFileKey': 'plot1',
                }.get(name, 'text')
    return rows


def fill_in_manifest(schema, rows):
    blank = BytesIO()
    MiappeSchemaHandler().write_manifest(
        schema, profile_id='p1', checklist_id=CHECKLIST, file_path=blank
    )
    workbook = openpyxl.load_workbook(blank)
    for component, row in rows.items():
        labels = {f['term_label']: f['term_name'] for f in schema['schemas'][component]}
        for cell in workbook[component][1]:
            name = labels[cell.value.replace(' (optional)', '')]
            workbook[component].cell(row=5, column=cell.column, value=row[name])
    manifest = BytesIO()
    workbook.save(manifest)
    manifest.seek(0)
    manifest.name = 'manifest.xlsx'
    return manifest


def upload(schema, rows):
    spreadsheet_class = get_schema_class('COPO_MIAPPE', SchemaClassType.SPREADSHEET)
    spreadsheet = spreadsheet_class(
        file=fill_in_manifest(schema, rows),
        profile_id='p1',
        schema_name='COPO_MIAPPE',
        checklist_id=CHECKLIST,
        component='schema_records',
    )
    loaded = spreadsheet.load_manifest('xls')
    messages = [call.kwargs['msg'] for call in schema['notify'].call_args_list]
    assert loaded, messages
    valid, errors = spreadsheet.validate()
    return spreadsheet, valid, errors


def test_a_filled_in_manifest_is_accepted(schema):
    rows = example_rows(schema)
    spreadsheet, valid, errors = upload(schema, rows)

    assert valid is True, errors
    assert set(spreadsheet.new_data) == set(rows)
    data_file = spreadsheet.new_data['data_file'].iloc[0]
    assert (data_file['file_name'], data_file['dataFileKey']) == ('plot.csv', 'plot1')


@pytest.mark.parametrize(
    'component, field, value',
    [
        ('study', 'studyTitle', ''),
        ('factor_assignment', 'expeFactorType', 'Not an allowed value'),
        ('data_file', 'study_id', 'ANOTHERSTUDY'),
    ],
)
def test_mistakes_in_a_manifest_are_reported(schema, component, field, value):
    rows = example_rows(schema)
    rows[component][field] = value

    _, valid, errors = upload(schema, rows)

    assert valid is False
    # Only the mistake is reported
    assert errors.count('<li>Sheet') == 1
    assert f'<strong>{component}</strong>' in errors


def test_the_table_lists_a_study_for_zenodo_only(schema):
    components = {name: [row] for name, row in example_rows(schema).items()}
    components['study'][0].update(
        status_zenodo='pending', accession_zenodo='', error_zenodo=''
    )
    record = {'study_id': 'ST1', 'schema_name': 'COPO_MIAPPE', 'components': components}

    with mock.patch.object(
        copo_schema.SchemaRecords,
        'get_all_records_columns',
        side_effect=lambda *args, **kwargs: [copy.deepcopy(record)],
    ), mock.patch.object(copo_schema, 'EnaFileTransfer') as transfers:
        transfers.return_value.get_all_records_columns.return_value = []
        table = copo_schema.generate_schema_record(
            'p1', checklist_id=CHECKLIST, study_id='ST1', schema_name='COPO_MIAPPE'
        )

    assert table['submission_repository'] == {'study': ['zenodo']}
    assert set(table['dataSet']) == set(components)
    study_columns = [column['data'] for column in table['columns']['study']]
    assert 'status_zenodo' in study_columns
    assert not [
        column for column in study_columns if column and 'ena' in column.split('_')
    ]


def test_the_schema_is_saved_and_its_blank_manifests_written(schema, tmp_path):
    handle = schema_da.handle_dict['schemas']
    with override_settings(MANIFEST_PATH=str(tmp_path)):
        MiappeSchemaHandler().update_schema(
            'COPO_MIAPPE', os.path.join(settings.BASE_DIR, SCHEMA_URL), '0.1'
        )

    query, update = handle.find_one_and_update.call_args.args
    assert query == {'name': 'COPO_MIAPPE'}
    assert update['$set']['version'] == '0.1'
    manifests = [name for name in os.listdir(tmp_path) if name.endswith('.xlsx')]
    assert len(manifests) == 2
