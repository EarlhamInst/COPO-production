'''Unit tests for how zeros and other values are read from the first two
columns of an uploaded manifest.

Zeros in the first two columns of each worksheet are read as blank. This was
done with `converters` in `pd.read_excel`, which pandas warned about because
`dtype` was given too. It is now done after the worksheets are read.

The expected values were recorded from the `converters` version, so these
tests pass with it too except `test_pandas_does_not_warn_about_converters`.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_manifest_zero_values.py
'''

import warnings
from datetime import datetime
from io import BytesIO
from unittest import mock

import pandas as pd
import pytest
from openpyxl import Workbook

from common.dal.schema_da import Schemas
from common.schemas.schema_handlers import base
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaSpreadsheet,
)


def manifest_file(sheets):
    workbook = Workbook()
    workbook.remove(workbook.active)
    for name, rows in sheets.items():
        sheet = workbook.create_sheet(name)
        for row in rows:
            sheet.append(row)
    file = BytesIO()
    workbook.save(file)
    file.seek(0)
    return file


def load(file, checklist_id='chk'):
    with mock.patch.object(base, 'ThreadLocal'), mock.patch.object(
        base, 'notify_schema_status'
    ), mock.patch.object(Schemas, 'get_collection_handle') as handle, mock.patch.object(
        Schemas, 'get_checklists', return_value={}
    ):
        # Without schemas, nothing is done to the worksheets after they are cleaned
        handle.return_value.find_one.return_value = {'schemas': {}, 'enums': {}}
        spreadsheet = DefaultSchemaSpreadsheet(
            file=file,
            profile_id='p1',
            schema_name='TEST',
            checklist_id=checklist_id,
            component='schema_records',
        )
        loaded = spreadsheet.load_manifest('xls')
    return loaded, spreadsheet.data


def read_manifest(sheets):
    '''The worksheets of a manifest after `load_manifest` has cleaned them'''
    loaded, data = load(manifest_file(sheets))
    assert loaded is True
    return data


def read_columns(values):
    '''`values` as read from the first, second and third columns'''
    rows = [['A', 'B', 'C', 'D'], *([value] * 3 + ['kept'] for value in values)]
    data = read_manifest({'study': rows})['study']
    return [data[column].tolist() for column in 'ABC']


def read_cell(value):
    # COPO's manifests have rows of text above the data
    return [column[0] for column in read_columns([value, 'text'])]


@pytest.mark.parametrize(
    'value, first_two_columns, other_columns',
    [
        (0, '', '0'),
        (0.0, '', '0'),
        (5, '5', '5'),
        (10, '10', '10'),
        (1.5, '1.5', '1.5'),
        (-1, '-1', '-1'),
        ('007', '007', '007'),
        ('S0', 'S0', 'S0'),
        ('0', '0', '0'),  # text, not a number
        ('0.0', '0.0', '0.0'),
        (2.5, '2.5', '2.5'),
        (False, '', 'False'),  # equal to 0
        (' x ', 'x', 'x'),
        ('NA', '', ''),
        ('N/A', '', ''),
        (None, '', ''),
        (True, 'True', 'True'),
        (datetime(2026, 1, 2), '2026-01-02 00:00:00', '2026-01-02 00:00:00'),
    ],
)
def test_values_are_read_as_they_were(value, first_two_columns, other_columns):
    assert read_cell(value) == [first_two_columns, first_two_columns, other_columns]


def test_zeros_are_blank_in_the_first_two_columns_of_every_worksheet():
    data = read_manifest(
        {
            'study': [['A', 'B', 'C'], [0, 'x', 0]],
            'sample': [['D', 'E', 'F'], ['y', 0, 0]],
        }
    )

    assert data['study'].values.tolist() == [['', 'x', '0']]
    assert data['sample'].values.tolist() == [['y', '', '0']]


def test_rows_with_only_zeros_in_the_first_two_columns_are_removed():
    data = read_manifest({'study': [['A', 'B', 'C'], ['x', 'y', 'z'], [0, 0, None]]})

    assert data['study'].values.tolist() == [['x', 'y', 'z']]


def test_a_column_without_a_heading_counts_as_one_of_the_first_two():
    data = read_manifest({'study': [[None, 'B', 'C'], [0, 0, 0]]})

    assert data['study'].columns.tolist() == ['B', 'C']
    assert data['study'].values.tolist() == [['', '0']]


@pytest.mark.parametrize(
    'values, first_two_columns, other_columns',
    [
        # Dates
        (
            [datetime(2026, 1, 2), datetime(2026, 1, 3)],
            ['2026-01-02', '2026-01-03'],
            ['2026-01-02 00:00:00', '2026-01-03 00:00:00'],
        ),
        ([datetime(2026, 1, 2), 'NA'], ['2026-01-02', ''], ['2026-01-02 00:00:00', '']),
        # Decimals
        ([1.5, 2.0], ['1.5', '2.0'], ['1.5', '2']),
        ([1.5, 'NA'], ['1.5', ''], ['1.5', '']),
        ([1.5, 2.0, 'NA'], ['1.5', '2', ''], ['1.5', '2', '']),
        ([1.5, 0.0], ['1.5', ''], ['1.5', '0']),
        # Whole numbers
        ([5, 6], ['5', '6'], ['5', '6']),
        ([5, 0], ['5', ''], ['5', '0']),
        ([5, 'NA'], ['5', ''], ['5', '']),
    ],
)
def test_columns_of_only_dates_or_numbers_are_read_as_they_were(
    values, first_two_columns, other_columns
):
    assert read_columns(values) == [first_two_columns, first_two_columns, other_columns]


def test_a_manifest_with_a_one_column_worksheet_is_not_loaded():
    file = manifest_file({'study': [['A'], ['x']]})

    loaded, _ = load(file)

    assert loaded is False


def test_pandas_does_not_warn_about_converters():
    with warnings.catch_warnings():
        warnings.simplefilter('error', pd.errors.ParserWarning)
        data = read_manifest({'study': [['A', 'B'], ['x', 'y']]})

    assert data['study'].values.tolist() == [['x', 'y']]
