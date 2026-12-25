'''Unit tests that the single-cell manifest layout is unchanged after its
formatting was moved into common/utils/manifest_layout.py

To execute these tests, run: $ pytest test/unit/manifests/test_singlecell_manifest_layout.py
'''

from io import BytesIO

from openpyxl import load_workbook

from common.utils.manifest_layout import DATA_START_ROW, SEPARATOR_TEXT
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaHandler,
)

CHECKLIST_ID = 'version_test'


def term(name, label, mandatory='M', description='', example='', term_type='string'):
    return {
        'term_name': name,
        'term_label': label,
        'term_description': description,
        'term_example': example,
        'term_type': term_type,
        CHECKLIST_ID: mandatory,
        'identifier': False,
        'identifier_prefix': '',
        'referenced_component': '',
    }


SINGLECELL_SCHEMA = {
    'name': 'TEST_SCHEMA',
    'checklists': {CHECKLIST_ID: {}},
    'enums': {'sex': ['female', 'male']},
    'schemas': {
        'study': [
            term(
                'study_id',
                'Study ID',
                description='Unique study identifier',
                example='STUDY001',
            ),
            term(
                'sex',
                'Sex',
                mandatory='O',
                description='Sex of the organism',
                term_type='enum',
            ),
        ],
    },
}


def write_workbook(schema=SINGLECELL_SCHEMA):
    file = BytesIO()
    DefaultSchemaHandler().write_manifest(
        schema, checklist_id=CHECKLIST_ID, file_path=file
    )
    file.seek(0)
    return load_workbook(file)


def write():
    return write_workbook()['study']


def test_singlecell_manifest_keeps_its_layout():
    sheet = write()

    assert [cell.value for cell in sheet[1]][:2] == ['Study ID', 'Sex (optional)']
    assert [cell.value for cell in sheet[2]][:2] == [
        'Unique study identifier',
        'Sex of the organism',
    ]
    assert sheet['A3'].value == 'STUDY001'
    assert sheet['A4'].value == SEPARATOR_TEXT
    assert sheet.protection.sheet


def test_singlecell_dropdowns_start_on_the_first_data_row():
    sheet = write()

    ranges = [
        str(validation.sqref) for validation in sheet.data_validations.dataValidation
    ]
    assert ranges == [f'B{DATA_START_ROW}:B1048576']


def test_singlecell_columns_are_wide_enough_for_their_descriptions():
    sheet = write()

    assert sheet.column_dimensions['A'].width >= len('Unique study identifier')


# Long dropdown lists (choices over 255 characters are stored on `data_values`)


def long_choices(prefix):
    # 30 choices of 20 characters each, well over the 255-character limit
    return [f'{prefix}_choice_{i:03d}_xxxx' for i in range(30)]


LONG_CHOICE_SCHEMA = {
    'name': 'TEST_SCHEMA',
    'checklists': {CHECKLIST_ID: {}},
    'enums': {
        'country': long_choices('country'),
        'tissue': long_choices('tissue'),
        'sex': ['female', 'male'],
    },
    'schemas': {
        'study': [
            term('study_id', 'Study ID'),
            term('country', 'Country', term_type='enum'),
            term('tissue', 'Tissue', term_type='enum'),
            term('sex', 'Sex', term_type='enum'),
        ],
    },
}


def validations(sheet):
    return {str(v.sqref): v.formula1 for v in sheet.data_validations.dataValidation}


def test_singlecell_long_dropdowns_each_get_their_own_data_values_column():
    workbook = write_workbook(LONG_CHOICE_SCHEMA)
    data_values = workbook['data_values']

    assert [data_values['A1'].value, data_values['B1'].value] == ['Country', 'Tissue']
    # Columns: A Study ID, B Country, C Tissue, D Sex
    assert validations(workbook['study']) == {
        f'B{DATA_START_ROW}:B1048576': 'data_values!$A$2:$A$31',
        f'C{DATA_START_ROW}:C1048576': 'data_values!$B$2:$B$31',
        f'D{DATA_START_ROW}:D1048576': '"female,male"',
    }
    assert validations(data_values) == {}


def test_singlecell_sheets_are_password_protected_and_data_values_is_hidden():
    workbook = write_workbook(LONG_CHOICE_SCHEMA)

    assert workbook['study'].protection.password
    assert workbook['data_values'].sheet_state == 'hidden'
    assert workbook['data_values'].protection.sheet
    assert workbook['data_values'].protection.password
