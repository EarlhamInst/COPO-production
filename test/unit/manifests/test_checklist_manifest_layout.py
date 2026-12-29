'''Unit tests for the layout of manifests written from ENA/COPO checklists.

Sample, read and barcoding (ERT) manifests are written by `write_manifest()` in
EnaChecklistHandler and read back by `load_manifest()` in `EnaChecklistSpreadsheet` class
They use the same layout as the single-cell manifests:

- row 1: field labels are in bold for mandatory field
- row 2: field descriptions are grey, italic and locked)
- row 3: field examples are grey, italic and locked)
- row 4: 'FILL OUT INFORMATION BELOW THIS LINE' is a green separator
- row 5 onwards: data provided by users as unlocked rows

For custom checklist XML files, the descriptions and examples are derived from each
field's <DESCRIPTION> and <EXAMPLE> (if present) and are blank when missing.

The upload manifest side must not read rows 2-4 as samples and validation errors must
still give the spreadsheet row. Validators report `index + 2`, so the data
index must not be reset after rows 2-4 are removed.

Manifests in the old layout (data from row 2) are still accepted.

To execute these tests, run: $ pytest test/unit/manifests/test_checklist_manifest_layout.py
'''

from io import BytesIO
from unittest import mock

import pandas as pd
import pytest
from openpyxl import load_workbook

from common.repositories.ena import checklists as handler
from common.utils.manifest_layout import (
    DATA_START_ROW,
    GUIDE_ROWS,
    SEPARATOR_TEXT,
    remove_guide_rows,
)

CHECKLIST_XML = '''<CHECKLIST_SET>
  <CHECKLIST accession="ERC000011" checklistType="Sample">
    <IDENTIFIERS><PRIMARY_ID>ERC000011</PRIMARY_ID></IDENTIFIERS>
    <DESCRIPTOR>
      <LABEL>Test checklist</LABEL>
      <NAME>Test checklist</NAME>
      <DESCRIPTION>Checklist used by unit tests</DESCRIPTION>
      <FIELD_GROUP restrictionType="Any number or none of the fields">
        <NAME>Fields</NAME>
        <FIELD>
          <LABEL>collection date</LABEL>
          <NAME>collection date</NAME>
          <DESCRIPTION>The date the sample was collected</DESCRIPTION>
          <EXAMPLE>2024-01-31</EXAMPLE>
          <FIELD_TYPE><TEXT_FIELD/></FIELD_TYPE>
          <MANDATORY>mandatory</MANDATORY>
          <MULTIPLICITY>single</MULTIPLICITY>
        </FIELD>
        <FIELD>
          <LABEL>habitat</LABEL>
          <NAME>habitat</NAME>
          <DESCRIPTION>Where the organism lives</DESCRIPTION>
          <FIELD_TYPE><TEXT_FIELD/></FIELD_TYPE>
          <MANDATORY>optional</MANDATORY>
          <MULTIPLICITY>single</MULTIPLICITY>
        </FIELD>
        <FIELD>
          <LABEL>sex</LABEL>
          <NAME>sex</NAME>
          <DESCRIPTION/>
          <FIELD_TYPE>
            <TEXT_CHOICE_FIELD>
              <TEXT_VALUE><VALUE>female</VALUE></TEXT_VALUE>
              <TEXT_VALUE><VALUE>male</VALUE></TEXT_VALUE>
            </TEXT_CHOICE_FIELD>
          </FIELD_TYPE>
          <MANDATORY>optional</MANDATORY>
          <MULTIPLICITY>single</MULTIPLICITY>
        </FIELD>
      </FIELD_GROUP>
    </DESCRIPTOR>
  </CHECKLIST>
</CHECKLIST_SET>'''


def field(name, mandatory='mandatory', description='', example='', **extra):
    return {
        'name': name,
        'label': name,
        'description': description,
        'example': example,
        'mandatory': mandatory,
        'multiplicity': 'single',
        'type': 'TEXT_FIELD',
        **extra,
    }


CHECKLIST = {
    'primary_id': 'ERC000011',
    'name': 'Test checklist',
    'fields': {
        'collection date': field(
            'collection date',
            description='The date the sample was collected',
            example='2024-01-31',
        ),
        'habitat': field(
            'habitat', mandatory='optional', description='Where the organism lives'
        ),
        'sex': field(
            'sex',
            mandatory='optional',
            type='TEXT_CHOICE_FIELD',
            choice=['female', 'male'],
        ),
    },
}

# Columns are sorted by mandatory then name
LABELS = ['collection date', 'habitat (optional)', 'sex (optional)']

SAMPLES = [
    {'collection date': '2024-02-01', 'habitat': 'forest', 'sex': 'female'},
    {'collection date': '2024-02-02', 'habitat': 'lake', 'sex': 'male'},
]


@pytest.fixture
def parse_checklist():
    with mock.patch.object(handler, 'get_env', return_value='user@example.com'):
        checklist_handler = handler.EnaChecklistHandler()
    return lambda xml=CHECKLIST_XML: checklist_handler._parse_checklist(xml)[0]


def write(checklist=CHECKLIST, samples=None):
    file = BytesIO()
    handler.write_manifest(checklist, with_read=False, samples=samples, file_path=file)
    file.seek(0)
    return file


def manifest_sheet(file):
    workbook = load_workbook(file)
    return workbook[(CHECKLIST['primary_id'] + ' ' + CHECKLIST['name'])[:31]]


def row_values(sheet, row):
    return [cell.value for cell in sheet[row]][: len(LABELS)]


# EnaChecklistHandler._parse_checklist


def test_description_and_example_are_read_from_the_checklist_xml(parse_checklist):
    collection_date = parse_checklist()['fields']['collection date']

    assert collection_date['description'] == 'The date the sample was collected'
    assert collection_date['example'] == '2024-01-31'


def test_missing_example_is_blank(parse_checklist):
    assert parse_checklist()['fields']['habitat']['example'] == ''


def test_empty_description_is_blank_and_does_not_skip_the_field(parse_checklist):
    sex = parse_checklist()['fields']['sex']

    assert sex['description'] == ''
    assert sex['example'] == ''


def test_fields_added_for_sample_checklists_have_a_description_and_example(
    parse_checklist,
):
    # 'Organism' and 'Sample' are added to every ERC checklist by the parser
    fields = parse_checklist()['fields']

    for name in ['organism', 'sample']:
        assert 'description' in fields[name]
        assert isinstance(fields[name].get('example', None), str)


# write_manifest


def test_blank_manifest_has_labels_descriptions_examples_and_separator():
    sheet = manifest_sheet(write())

    assert row_values(sheet, 1) == LABELS
    assert row_values(sheet, 2) == [
        'The date the sample was collected',
        'Where the organism lives',
        None,
    ]
    assert row_values(sheet, 3) == ['2024-01-31', None, None]
    assert sheet['A4'].value == SEPARATOR_TEXT
    assert sheet.max_row == GUIDE_ROWS + 1  # No data rows


def test_samples_start_on_the_first_data_row_and_do_not_overwrite_the_separator():
    sheet = manifest_sheet(write(samples=SAMPLES))

    assert sheet['A4'].value == SEPARATOR_TEXT
    assert row_values(sheet, DATA_START_ROW) == ['2024-02-01', 'forest', 'female']
    assert row_values(sheet, DATA_START_ROW + 1) == ['2024-02-02', 'lake', 'male']


def test_dropdowns_start_on_the_first_data_row():
    sheet = manifest_sheet(write())

    ranges = [
        str(validation.sqref) for validation in sheet.data_validations.dataValidation
    ]
    assert ranges == [f'C{DATA_START_ROW}:C1048576']


def test_manifest_sheet_is_protected_and_data_rows_are_unlocked():
    sheet = manifest_sheet(write())

    assert sheet.protection.sheet
    assert (
        sheet.row_dimensions[DATA_START_ROW].protection is None
        or not sheet.row_dimensions[DATA_START_ROW].protection.locked
    )


def test_columns_without_a_description_are_still_visible():
    # 'sex' has no description, so its width must come from its label instead
    sheet = manifest_sheet(write())

    assert sheet.column_dimensions['C'].width >= len('sex (optional)')


def test_checklist_saved_before_examples_were_parsed_can_still_be_written():
    # Checklists stored in the database before this change have no 'example'
    old_checklist = {
        **CHECKLIST,
        'fields': {
            name: {key: value for key, value in values.items() if key != 'example'}
            for name, values in CHECKLIST['fields'].items()
        },
    }

    sheet = manifest_sheet(write(old_checklist))

    assert row_values(sheet, 3) == [None, None, None]


# remove_guide_rows / EnaChecklistSpreadsheet.load_manifest


def read_back(file):
    # Read a manifest the way load_manifest() does
    return pd.read_excel(file, keep_default_na=False)


def test_guide_rows_are_removed_and_the_index_still_gives_the_spreadsheet_row():
    data = remove_guide_rows(read_back(write(samples=SAMPLES)))

    assert data['habitat (optional)'].tolist() == ['forest', 'lake']
    # Validators report `index + 2` as the row number
    assert [index + 2 for index in data.index] == [DATA_START_ROW, DATA_START_ROW + 1]


def test_blank_manifest_in_the_new_layout_has_no_data_rows():
    assert remove_guide_rows(read_back(write())).empty


def test_manifest_in_the_old_layout_is_read_from_row_2():
    old_layout = pd.DataFrame({'collection date': ['2024-02-01', '2024-02-02']})

    data = remove_guide_rows(old_layout)

    assert data['collection date'].tolist() == ['2024-02-01', '2024-02-02']
    assert [index + 2 for index in data.index] == [2, 3]


@pytest.fixture
def load_manifest():
    def load(file):
        spreadsheet = handler.EnaChecklistSpreadsheet.__new__(
            handler.EnaChecklistSpreadsheet
        )
        spreadsheet.profile_id = 'profile_1'
        spreadsheet.checklist_id = CHECKLIST['primary_id']
        spreadsheet.checklist = CHECKLIST
        spreadsheet.component_info = 'sample_info'
        spreadsheet.file = file
        with mock.patch.object(handler, 'notify_ena_object_status') as notify:
            loaded = spreadsheet.load_manifest('xls')
        return loaded, spreadsheet, notify

    return load


def test_uploaded_manifest_does_not_read_the_guide_rows_as_samples(load_manifest):
    loaded, spreadsheet, _ = load_manifest(write(samples=SAMPLES))

    assert loaded
    assert spreadsheet.new_data['habitat'].tolist() == ['forest', 'lake']
    assert [index + 2 for index in spreadsheet.new_data.index] == [
        DATA_START_ROW,
        DATA_START_ROW + 1,
    ]


def test_blank_rows_between_samples_are_not_read_as_samples(load_manifest):
    with_blank_row = (
        SAMPLES[:1] + [{'collection date': '', 'habitat': '', 'sex': ''}] + SAMPLES[1:]
    )

    _, spreadsheet, _ = load_manifest(write(samples=with_blank_row))

    assert spreadsheet.new_data['habitat'].tolist() == ['forest', 'lake']


# Long dropdown lists (choices over 255 characters are stored on `data_values`)


def long_choices(prefix):
    # 30 choices of 20 characters each, well over the 255-character limit
    return [f'{prefix}_choice_{i:03d}_xxxx' for i in range(30)]


LONG_CHOICE_CHECKLIST = {
    'primary_id': 'ERC000011',
    'name': 'Test checklist',
    'fields': {
        'collection date': field('collection date'),
        'country': field(
            'country', type='TEXT_CHOICE_FIELD', choice=long_choices('country')
        ),
        'habitat': field(
            'habitat', type='TEXT_CHOICE_FIELD', choice=long_choices('habitat')
        ),
        'sex': field('sex', type='TEXT_CHOICE_FIELD', choice=['female', 'male']),
    },
}


def validations(sheet):
    return {str(v.sqref): v.formula1 for v in sheet.data_validations.dataValidation}


def test_each_long_dropdown_list_gets_its_own_data_values_column():
    workbook = load_workbook(write(LONG_CHOICE_CHECKLIST))
    data_values = workbook['data_values']

    assert data_values['A1'].value == 'country'
    assert data_values['A2'].value == long_choices('country')[0]
    assert data_values['B1'].value == 'habitat'
    assert data_values['B2'].value == long_choices('habitat')[0]


def test_long_dropdowns_are_on_the_manifest_sheet_and_point_at_their_own_column():
    workbook = load_workbook(write(LONG_CHOICE_CHECKLIST))
    sheet = workbook[
        (LONG_CHOICE_CHECKLIST['primary_id'] + ' ' + LONG_CHOICE_CHECKLIST['name'])[:31]
    ]

    # Columns: A collection date, B country, C habitat, D sex
    assert validations(sheet) == {
        f'B{DATA_START_ROW}:B1048576': 'data_values!$A$2:$A$31',
        f'C{DATA_START_ROW}:C1048576': 'data_values!$B$2:$B$31',
        f'D{DATA_START_ROW}:D1048576': '"female,male"',
    }
    assert validations(workbook['data_values']) == {}


def test_data_values_sheet_is_hidden_and_password_protected():
    data_values = load_workbook(write(LONG_CHOICE_CHECKLIST))['data_values']

    assert data_values.sheet_state == 'hidden'
    assert data_values.protection.sheet
    assert data_values.protection.password


def test_manifest_sheet_is_password_protected():
    assert manifest_sheet(write()).protection.password


def test_short_dropdown_lists_do_not_add_a_data_values_sheet():
    assert 'data_values' not in load_workbook(write()).sheetnames
