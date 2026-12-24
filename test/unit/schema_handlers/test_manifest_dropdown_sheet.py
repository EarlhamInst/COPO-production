'''Unit tests that generated manifests can be amended and uploaded again.

Dropdown lists of over 255 characters are stored in a hidden `data_values`
worksheet that has a column for each list.

A manifest with only one such list, like the Spatial Transcriptomics 
image (STX-FISH) one, was rejected because worksheets with one column 
are not allowed.

To execute these tests, run:
$ pytest test/unit/schema_handlers/test_manifest_dropdown_sheet.py
'''

from io import BytesIO

import pytest
from openpyxl import load_workbook

from common.utils.manifest_layout import DATA_VALUES_WORKSHEET_NAME
from src.apps.copo_schema_submission.utils.SingleCellSchemasHandler import (
    SingleCellSchemasHandler,
)
from test.unit.manifests.test_singlecell_manifest_layout import (
    CHECKLIST_ID,
    long_choices,
    term,
)
from test.unit.schema_handlers.test_manifest_zero_values import load, manifest_file


def written_manifest(long_lists):
    '''A manifest that has `long_lists` dropdown lists of over 255 characters'''
    names = [f'list{n}' for n in range(long_lists)]
    schema = {
        'name': 'TEST_SCHEMA',
        'checklists': {CHECKLIST_ID: {}},
        'enums': {name: long_choices(name) for name in names},
        'schemas': {
            'study': [
                term('study_id', 'Study ID', example='STUDY001'),
                term('title', 'Title', example='A title'),
                *[term(name, name, term_type='enum') for name in names],
            ]
        },
    }
    file = BytesIO()
    SingleCellSchemasHandler().write_manifest(
        schema, checklist_id=CHECKLIST_ID, file_path=file
    )
    file.seek(0)
    return file


@pytest.mark.parametrize('long_lists', [0, 1, 2])
def test_a_manifest_that_copo_wrote_is_loaded(long_lists):
    file = written_manifest(long_lists)
    workbook = load_workbook(file)
    columns = (
        workbook[DATA_VALUES_WORKSHEET_NAME].max_column
        if DATA_VALUES_WORKSHEET_NAME in workbook.sheetnames
        else 0
    )
    assert columns == long_lists
    file.seek(0)

    loaded, data = load(file, CHECKLIST_ID)

    assert loaded is True
    assert list(data) == ['study']


def test_a_one_column_worksheet_is_still_rejected_beside_the_dropdown_lists():
    file = manifest_file(
        {'study': [['A'], ['x']], DATA_VALUES_WORKSHEET_NAME: [['List'], ['choice']]}
    )

    loaded, _ = load(file)

    assert loaded is False
