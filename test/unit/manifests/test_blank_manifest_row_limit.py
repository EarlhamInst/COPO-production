'''Unit tests for limiting how many rows of a blank sample manifest can be filled in.

A profile type can limit a blank sample manifest's rows (see
`ProfileTypeHooks.get_blank_sample_manifest_row_limit`), e.g. to the number
of samples left to upload. Only that many rows below the separator row can be
filled in: the rows below them are locked and greyed out.

To execute these tests, run: $ pytest test/unit/manifests/test_blank_manifest_row_limit.py
'''

from io import BytesIO

import openpyxl
import pytest

from common.repositories.ena.checklists import write_manifest
from common.utils.manifest_layout import DATA_START_ROW

CHECKLIST = {
    'primary_id': 'ERC000011',
    'name': 'ENA default sample checklist',
    'fields': {
        'organism': {
            'name': 'organism',
            'label': 'Organism',
            'mandatory': 'mandatory',
            'type': 'TEXT_FIELD',
        },
        'sex': {
            'name': 'sex',
            'label': 'Sex',
            'mandatory': 'optional',
            'type': 'TEXT_CHOICE_FIELD',
            'choice': ['female', 'male'],
        },
    },
}


def manifest_worksheet(editable_row_count):
    file = BytesIO()
    write_manifest(
        CHECKLIST,
        with_read=False,
        file_path=file,
        editable_row_count=editable_row_count,
    )
    return openpyxl.load_workbook(BytesIO(file.getvalue())).worksheets[0]


def is_locked(worksheet, row):
    # Rows that can be filled in are unlocked by their row format since the
    # manifest's cells are only written for its guide rows
    row_dimension = worksheet.row_dimensions[row]
    return row_dimension.protection.locked if row_dimension.s else True


# The manifest layout has four guide rows (header, description, example and
# the `FILL OUT INFORMATION BELOW THIS LINE` separator) so data starts on row 5
FIRST_DATA_ROW = DATA_START_ROW


@pytest.mark.parametrize('editable_row_count', [1, 5])
def test_only_the_rows_within_the_limit_are_editable(editable_row_count):
    worksheet = manifest_worksheet(editable_row_count)

    assert worksheet.protection.sheet
    assert worksheet.protection.password
    for row in range(1, FIRST_DATA_ROW):
        assert is_locked(worksheet, row)  # guide rows
    for row in range(FIRST_DATA_ROW, FIRST_DATA_ROW + editable_row_count):
        assert not is_locked(worksheet, row)
    assert is_locked(worksheet, FIRST_DATA_ROW + editable_row_count)


def test_rows_below_the_editable_rows_are_greyed_out():
    worksheet = manifest_worksheet(5)

    rules = {str(rule.sqref): rule for rule in worksheet.conditional_formatting}
    greyed_out = rules[f'A{FIRST_DATA_ROW + 5}:B1048576']
    assert greyed_out.rules[0].dxf.fill.bgColor.rgb.endswith('D3D3D3')


def test_editable_rows_keep_the_text_format():
    worksheet = manifest_worksheet(5)

    assert worksheet.row_dimensions[FIRST_DATA_ROW].number_format == '@'


def test_manifest_without_a_row_limit_has_no_greyed_out_rows():
    worksheet = manifest_worksheet(None)

    rules = [str(rule.sqref) for rule in worksheet.conditional_formatting]
    assert not any(rule.endswith(':B1048576') for rule in rules)
    assert not is_locked(worksheet, FIRST_DATA_ROW)
    assert not is_locked(worksheet, FIRST_DATA_ROW + 999)
