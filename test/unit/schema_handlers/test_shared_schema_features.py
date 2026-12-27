'''Unit tests for features that every schema-based submission shares.

- `checklists_filter`: an optional schema worksheet that limits the
  checklists offered on a schema's page to those matching the values that
  the schema's handler gives (`get_checklist_filter_values`).
- Allowed values like 'None' or 'NA' are kept in the dropdown menus.
- A schema that fails to update does not stop the others from updating.
- Each manifest has a hidden worksheet with the checklist it was made for
  and an uploaded manifest made for another checklist is rejected.
- The field that a blank manifest writes each sample's name to.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_shared_schema_features.py
'''

from io import BytesIO
from unittest import mock

import pandas as pd
import pytest
from django.test import override_settings
from openpyxl import load_workbook

from common.dal.schema_da import Schemas
from common.schemas.schema_handlers import base
from common.schemas.schema_handlers.base import (
    CHECKLIST_ID_COLUMN,
    CHECKLIST_SHEET_NAME,
    SchemaHandler,
)
from common.schemas.schema_handlers.update import update_all_schemas
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaHandler,
    DefaultSchemaSpreadsheet,
)
from test.unit.manifests.test_singlecell_manifest_layout import (
    CHECKLIST_ID,
    SINGLECELL_SCHEMA,
)
from test.unit.schema_handlers.test_schema_updates_and_sheets import (
    PlainHandler,
    logged_warnings,
)


def schema_workbook(enums=None, checklists_filter=None):
    sheets = {
        'allowed_values': pd.DataFrame(enums or {'sex': ['female', 'male']}),
        'components': pd.DataFrame({'key': ['study'], 'name': ['Study']}),
        'standards': pd.DataFrame({'key': ['s1'], 'name': ['Standard']}),
        'technologies': pd.DataFrame({'key': ['t1'], 'name': ['Technology']}),
        'term_mapping': pd.DataFrame({'copo_name': ['study_id'], 'ena': ['study']}),
        'checklists': pd.DataFrame({'key': ['chk'], 'name': ['Checklist']}),
        'data': pd.DataFrame(
            {
                'component_name': ['study'],
                'term_name': ['study_id'],
                'term_label': ['Study ID'],
                'term_type': ['string'],
                'term_regex': [None],
                'identifier': [True],
                'referenced_component': [None],
                'chk': ['M'],
            }
        ),
    }
    if checklists_filter is not None:
        sheets['checklists_filter'] = pd.DataFrame(checklists_filter)
    file = BytesIO()
    with pd.ExcelWriter(file, engine='xlsxwriter') as writer:
        for name, df in sheets.items():
            df.to_excel(writer, sheet_name=name, index=False)
    file.seek(0)
    return pd.ExcelFile(file)


def parse(workbook):
    with mock.patch.object(base.logger, 'log') as log:
        schema = PlainHandler()._parse_schemas('TEST', workbook)
    return schema, logged_warnings(log)


# --- Checklists filter ---


def test_a_schema_without_a_checklists_filter_has_none_and_no_warning():
    schema, warnings = parse(schema_workbook())

    assert schema['checklists_filter'] == []
    assert not any('checklists_filter' in warning for warning in warnings)


def test_a_schemas_checklists_filter_is_kept_with_the_schema():
    schema, _ = parse(
        schema_workbook(checklists_filter={'key': ['chk'], 'sample_type': ['Tissue']})
    )

    assert schema['checklists_filter'] == [{'key': 'chk', 'sample_type': 'Tissue'}]


def test_checklists_are_filtered_by_the_profiles_values_by_default():
    profile = {'_id': 'p1', 'sample_type': 'Tissue'}

    assert SchemaHandler().get_checklist_filter_values(profile) == [profile]


# --- Allowed values ---


def test_allowed_values_that_pandas_reads_as_missing_are_kept():
    schema, _ = parse(schema_workbook(enums={'answer': ['None', 'NA', 'null', 'Yes']}))

    assert schema['enums']['answer'] == ['None', 'NA', 'null', 'Yes']


# --- Updating schemas ---


@override_settings(
    COPO_SCHEMA_URL={'BROKEN': {'url': 'broken.xlsx'}, 'WORKING': {'url': 'ok.xlsx'}}
)
def test_a_schema_that_fails_to_update_does_not_stop_the_others():
    handler = mock.Mock()
    handler.return_value.update_schema.side_effect = [Exception('Bad sheet'), None]

    with mock.patch(
        'common.schemas.schema_handlers.update.get_schema_class', return_value=handler
    ), mock.patch('common.schemas.schema_handlers.update.logger'):
        update_all_schemas()

    assert [c.args[0] for c in handler.return_value.update_schema.call_args_list] == [
        'BROKEN',
        'WORKING',
    ]


# --- Checklist of a manifest ---


def write_manifest():
    file = BytesIO()
    DefaultSchemaHandler().write_manifest(
        SINGLECELL_SCHEMA, checklist_id=CHECKLIST_ID, file_path=file
    )
    file.seek(0)
    return file


def test_a_manifest_records_the_checklist_it_was_made_for_in_a_hidden_sheet():
    sheet = load_workbook(write_manifest())[CHECKLIST_SHEET_NAME]

    assert sheet.sheet_state == 'hidden'
    assert sheet['A1'].value == CHECKLIST_ID_COLUMN
    assert sheet['A2'].value == CHECKLIST_ID


OTHER_CHECKLIST_ID = 'other_checklist'


def load(file, checklist_id):
    spreadsheet_kwargs = dict(
        file=file,
        profile_id='p1',
        schema_name=SINGLECELL_SCHEMA['name'],
        checklist_id=checklist_id,
        component='schema_records',
    )
    with mock.patch.object(base, 'ThreadLocal'), mock.patch.object(
        base, 'notify_schema_status'
    ) as notify, mock.patch.object(
        Schemas, 'get_collection_handle'
    ) as get_collection_handle, mock.patch.object(
        Schemas, 'get_checklists', return_value={}
    ):
        # A new copy for each read since the spreadsheet changes what it reads.
        # Its terms are in another checklist too
        get_collection_handle.return_value.find_one.side_effect = lambda *args: {
            'schemas': {
                component: [{**term, OTHER_CHECKLIST_ID: 'M'} for term in terms]
                for component, terms in SINGLECELL_SCHEMA['schemas'].items()
            },
            'enums': SINGLECELL_SCHEMA['enums'],
            'components': {},
        }
        loaded = DefaultSchemaSpreadsheet(**spreadsheet_kwargs).load_manifest('xls')
    errors = [
        c.kwargs['msg'] for c in notify.call_args_list if c.kwargs['action'] == 'error'
    ]
    return loaded, errors


def test_a_manifest_made_for_the_selected_checklist_is_loaded():
    loaded, errors = load(write_manifest(), CHECKLIST_ID)

    assert errors == [], errors
    assert loaded is True
    assert errors == []


def test_a_manifest_made_for_another_checklist_is_rejected():
    loaded, errors = load(write_manifest(), OTHER_CHECKLIST_ID)

    assert loaded is False
    assert DefaultSchemaSpreadsheet.messages['incorrect_manifest'] in errors[0]


# --- Blank manifests ---


def test_blank_manifests_write_sample_names_to_the_sample_identifier_by_default():
    handler = DefaultSchemaHandler()

    with mock.patch.object(
        Schemas, 'get_identifier_map', return_value={'sample': 'sample_id'}
    ):
        assert handler.get_sample_name_field({}) == 'sample_id'


def test_a_schema_can_write_sample_names_to_another_field():
    class OtherHandler(DefaultSchemaHandler):
        sample_name_field = 'specimen_name'

    assert OtherHandler().get_sample_name_field({}) == 'specimen_name'


def test_manifest_uploads_keep_no_existing_rows_by_default():
    record = {'components': {'sample': [{'sample_id': 'S1'}]}}

    SchemaHandler().carry_over_existing_rows('p1', {}, {'components': {}}, record)

    assert record == {'components': {'sample': [{'sample_id': 'S1'}]}}
