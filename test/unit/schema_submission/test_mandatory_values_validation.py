'''Unit tests for reporting missing mandatory values in a schema manifest.

A missing value is reported with the worksheet, column and row it is missing
from, unless the profile's type gives its own message for it

To execute these tests, run: $ pytest test/unit/schema_submission/test_mandatory_values_validation.py
'''

from unittest import mock

import pandas as pd
from bson import ObjectId

from src.apps.copo_schema_submission.utils.validator import schema_validators
from src.apps.copo_schema_submission.utils.validator.schema_validators import (
    MandatoryValuesValidator,
)
from src.apps.ei_edp.utils.validation_messages import MESSAGES as EDP_MESSAGES

PROFILE_ID = str(ObjectId())
SCHEMA = {
    'study_id': {'mandatory': 'M', 'term_label': 'Study ID'},
    'sample_return': {'mandatory': 'M', 'term_label': 'Sample Return'},
}


def validate(profile_type, data):
    profile = {'_id': ObjectId(PROFILE_ID), 'type': profile_type}
    with mock.patch.object(schema_validators, 'Profile') as profile_da:
        profile_da.return_value.get_record.return_value = profile
        errors, _, flag, _ = MandatoryValuesValidator(
            profile_id=PROFILE_ID,
            schema=SCHEMA,
            component='study',
            data=pd.DataFrame(data),
            fields=None,
            errors=[],
            warnings=[],
            flag=True,
            missing_mandatory_column_count=0,
        ).validate()
    return errors, flag, profile_da


def test_a_missing_value_is_reported_with_its_column_and_row():
    errors, flag, _ = validate('genomics', {'study_id': ['S1'], 'sample_return': ['']})

    assert flag is False
    assert len(errors) == 1
    assert 'Sample Return' in errors[0]
    assert 'study' in errors[0]


def test_a_profile_type_can_give_its_own_message():
    errors, flag, _ = validate('ei_edp', {'study_id': ['S1'], 'sample_return': ['']})

    assert flag is False
    assert errors == [EDP_MESSAGES['missing_value_sample_return']]


def test_the_profile_is_not_read_when_no_value_is_missing():
    errors, flag, profile_da = validate(
        'ei_edp', {'study_id': ['S1'], 'sample_return': ['Yes']}
    )

    assert (errors, flag) == ([], True)
    profile_da.return_value.get_record.assert_not_called()
