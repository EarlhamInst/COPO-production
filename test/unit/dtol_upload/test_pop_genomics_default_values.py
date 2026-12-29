'''Unit test for the values that fill blank optional columns of population genomics
manifests: each must be a value that the column's validation allows.

To execute this test, run: $ pytest test/unit/dtol_upload/test_pop_genomics_default_values.py
'''

import pytest

from common.schema_versions.lookup.dtol_lookups import (
    DTOL_ENUMS,
    POP_GENOMICS_OPTIONAL_COLUMNS_DEFAULT_VALUES_MAPPING,
)


@pytest.mark.parametrize(
    'column, default_value',
    [
        (column, value)
        for column, value in POP_GENOMICS_OPTIONAL_COLUMNS_DEFAULT_VALUES_MAPPING.items()
        if column in DTOL_ENUMS
    ],
)
def test_default_value_is_allowed(column, default_value):
    allowed_values = DTOL_ENUMS[column]
    if isinstance(allowed_values, dict):
        allowed_values = allowed_values['ERGA']

    assert default_value in allowed_values
