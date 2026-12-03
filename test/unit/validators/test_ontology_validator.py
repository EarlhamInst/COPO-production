'''Tests for OntologyValidator row numbers.

The validator reports errors with the spreadsheet row, which is the data
index + 2 (the index starts at 0 and row 1 holds the labels). In the new
manifest layout the description, example and separator rows (Excel rows 2-4)
are removed without resetting the index, so the first sample has index 3 and
must be reported as row 5. In the old layout the first sample has index 0 and
must be reported as row 2.

The validator used to loop over `range(len(data))` and look values up by
index label, so it raised `KeyError: 0` once the guide rows were removed, and
it reported `i + 1` instead of `i + 2`.
'''

from unittest import mock

import pandas as pd
import pytest

from common.utils.manifest_layout import SEPARATOR_TEXT, remove_blank_rows, remove_guide_rows
from common.validators.ena_validators import ena_checklist_validators
from common.validators.ena_validators.ena_checklist_validators import OntologyValidator

CHECKLIST = {
    'fields': {
        'organism part': {
            'name': 'organism part',
            'label': 'organism part',
            'type': 'ONTOLOGY',
            'ontology': 'UBERON:0000465',
            'ontology_link': 'https://www.ebi.ac.uk/ols4/ontologies/uberon',
        },
    },
}

VALID = 'heart'
INVALID = 'not a body part'


def new_layout(*samples):
    # The sheet as `xl.parse` returns it: rows 2-4 are the guide rows
    rows = ['The part of the organism sampled', 'heart', SEPARATOR_TEXT, *samples]
    data = pd.DataFrame({'organism part': rows})
    return remove_blank_rows(remove_guide_rows(data))


def old_layout(*samples):
    data = pd.DataFrame({'organism part': list(samples)})
    return remove_blank_rows(remove_guide_rows(data))


def validate(data):
    validator = OntologyValidator(
        profile_id='test-profile',
        fields=[],
        data=data,
        errors=[],
        warnings=[],
        flag=True,
        checklist=CHECKLIST,
    )
    with mock.patch.object(ena_checklist_validators, 'checkOntologyTerm',
                           side_effect=lambda ontology_id, ancestor, term: term == VALID):
        return validator.validate()


def reported_rows(errors):
    return [int(error.split('at row <strong>')[1].split('</strong>')[0]) for error in errors]


@pytest.mark.parametrize('layout, first_row', [(new_layout, 5), (old_layout, 2)])
def test_invalid_term_in_the_first_sample_is_reported_at_its_spreadsheet_row(layout, first_row):
    errors, _, flag, _ = validate(layout(INVALID))

    assert flag is False
    assert reported_rows(errors) == [first_row]


@pytest.mark.parametrize('layout, first_row', [(new_layout, 5), (old_layout, 2)])
def test_each_invalid_term_is_reported_at_its_own_row(layout, first_row):
    errors, _, _, _ = validate(layout(INVALID, VALID, INVALID))

    assert reported_rows(errors) == [first_row, first_row + 2]


def test_blank_row_between_samples_does_not_shift_the_row_numbers():
    # Excel rows: 5 valid, 6 blank (dropped), 7 invalid
    errors, _, _, _ = validate(new_layout(VALID, '', INVALID))

    assert reported_rows(errors) == [7]


def test_guide_rows_are_not_checked_as_ontology_terms():
    # The description and separator are not valid terms, so checking them would add errors
    errors, _, flag, _ = validate(new_layout(VALID))

    assert errors == []
    assert flag is True


def test_blank_values_are_not_checked():
    errors, _, flag, _ = validate(new_layout(VALID, ''))

    assert errors == []
    assert flag is True
