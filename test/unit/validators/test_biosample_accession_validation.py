'''Unit tests for checking manifest BioSample accessions against ENA, in the
ENA checklist validator (with ena.samples.get_webin_sample) and the single-cell
validator (with ena.samples.get_public_sample).

A BioSample that isn't one of the profile's COPO samples is looked up at ENA:
its TAXON_ID (and, for single-cell, SCIENTIFIC_NAME) must match the manifest.

To execute these tests, run: $ pytest test/unit/validators/test_biosample_accession_validation.py
'''

from unittest import mock

import pandas as pd
import pytest

from common.repositories.ena import validators as ena_validators
from common.repositories.ena.samples import RegisteredSample
from common.validators.validator import Validator
from src.apps.copo_schema_submission.utils.validator import SingleCellSchemaValidators

ACCESSION = 'SAMEA123456789'
HUMAN = RegisteredSample('ERS0000001', '9606', 'Homo sapiens')


# --- ENA checklist manifests ---


CHECKLIST = {
    'fields': {
        'biosampleAccession': {
            'type': 'BIOSAMPLEACCESSION_FIELD',
            'label': 'BioSample',
        },
        'TAXON_ID': {'type': 'TEXT_FIELD', 'label': 'Taxon ID'},
    }
}


def validate_checklist(taxon_id, registered):
    data = pd.DataFrame({'biosampleAccession': [ACCESSION], 'TAXON_ID': [taxon_id]})
    lookup = (
        {'side_effect': registered}
        if isinstance(registered, Exception)
        else {'return_value': registered}
    )
    with mock.patch.object(ena_validators, 'Sample') as sample, mock.patch.object(
        ena_validators, 'get_webin_sample', **lookup
    ) as get_sample, mock.patch.object(ena_validators, 'logger'):
        sample.return_value.get_all_records_columns.return_value = []
        errors, _, flag, _ = ena_validators.IncorrectValueValidator(
            profile_id='p1',
            fields=[],
            data=data,
            errors=[],
            warnings=[],
            flag=True,
            checklist=CHECKLIST,
        ).validate()
    return errors, flag, data, get_sample


def test_checklist_biosample_with_matching_taxon_is_accepted():
    errors, flag, data, get_sample = validate_checklist('9606', HUMAN)

    assert (errors, flag) == ([], True)
    get_sample.assert_called_once_with(ACCESSION)
    # The SRA accession ENA has for the sample is kept for the submission
    assert data[f'{Validator.PREFIX_4_NEW_FIELD}sraAccession'][0] == 'ERS0000001'


def test_checklist_biosample_with_another_taxon_is_rejected():
    errors, flag, _, _ = validate_checklist('10090', HUMAN)

    assert flag is False
    assert len(errors) == 1
    assert '10090' in errors[0] and ACCESSION in errors[0]


def test_checklist_biosample_unknown_to_ena_is_rejected():
    errors, flag, _, _ = validate_checklist('9606', None)

    assert flag is False
    assert 'a valid BioSample Accession' in errors[0]


def test_checklist_biosample_that_cannot_be_checked_is_reported():
    errors, flag, _, _ = validate_checklist('9606', ConnectionError('refused'))

    assert flag is False
    assert len(errors) == 1
    assert ACCESSION in errors[0]
    assert 'a valid BioSample Accession' not in errors[0]


def test_checklist_biosample_that_is_a_copo_sample_is_not_looked_up():
    data = pd.DataFrame({'biosampleAccession': [ACCESSION], 'TAXON_ID': ['9606']})
    with mock.patch.object(ena_validators, 'Sample') as sample, mock.patch.object(
        ena_validators, 'get_webin_sample'
    ) as get_sample:
        sample.return_value.get_all_records_columns.return_value = [
            {'biosampleAccession': ACCESSION, 'TAXON_ID': '9606'}
        ]
        ena_validators.IncorrectValueValidator(
            profile_id='p1',
            fields=[],
            data=data,
            errors=[],
            warnings=[],
            flag=True,
            checklist=CHECKLIST,
        ).validate()

    get_sample.assert_not_called()


# --- Single-cell manifests ---


SCHEMA = {
    'biosample_accession': {
        'term_type': 'BIOSAMPLEACCESSION_FIELD',
        'term_label': 'BioSample Accession',
    },
    'taxon_id': {'term_type': 'string', 'term_label': 'Taxon ID'},
    'scientific_name': {'term_type': 'string', 'term_label': 'Scientific Name'},
}


def validate_singlecell(taxon_id, scientific_name, registered):
    data = pd.DataFrame(
        {
            'biosample_accession': [ACCESSION],
            'taxon_id': [taxon_id],
            'scientific_name': [scientific_name],
        }
    )
    lookup = (
        {'side_effect': registered}
        if isinstance(registered, Exception)
        else {'return_value': registered}
    )
    with mock.patch.object(
        SingleCellSchemaValidators, 'Sample'
    ) as sample, mock.patch.object(
        SingleCellSchemaValidators, 'get_profile', return_value=None
    ), mock.patch.object(
        SingleCellSchemaValidators, 'get_public_sample', **lookup
    ) as get_sample, mock.patch.object(
        SingleCellSchemaValidators, 'logger'
    ):
        sample.return_value.get_all_records_columns.return_value = []
        errors, _, flag, _ = SingleCellSchemaValidators.IncorrectValueValidator(
            profile_id='p1',
            fields=[],
            data=data,
            errors=[],
            warnings=[],
            flag=True,
            schema=SCHEMA,
            component='sample',
        ).validate()
    return errors, flag, get_sample


def test_singlecell_biosample_matching_taxon_and_name_is_accepted():
    errors, flag, get_sample = validate_singlecell('9606', 'Homo sapiens', HUMAN)

    assert (errors, flag) == ([], True)
    get_sample.assert_called_once_with(ACCESSION)


@pytest.mark.parametrize(
    'taxon_id, scientific_name, wrong',
    [
        ('10090', 'Homo sapiens', 'TAXON_ID'),
        ('9606', 'Mus musculus', 'SCIENTIFIC_NAME'),
    ],
)
def test_singlecell_biosample_with_another_taxon_or_name_is_rejected(
    taxon_id, scientific_name, wrong
):
    errors, flag, _ = validate_singlecell(taxon_id, scientific_name, HUMAN)

    assert flag is False
    assert len(errors) == 1
    assert wrong in errors[0]


def test_singlecell_numeric_taxon_id_is_compared_as_text():
    # pandas reads a taxon ID column as numbers
    errors, flag, _ = validate_singlecell(9606, 'Homo sapiens', HUMAN)

    assert (errors, flag) == ([], True)


def test_singlecell_biosample_unknown_to_ena_is_rejected():
    errors, flag, _ = validate_singlecell('9606', 'Homo sapiens', None)

    assert flag is False
    assert 'a valid Biosample Accession' in errors[0]


def test_singlecell_biosample_that_cannot_be_checked_is_reported():
    errors, flag, _ = validate_singlecell(
        '9606', 'Homo sapiens', ConnectionError('refused')
    )

    assert flag is False
    assert len(errors) == 1
    assert ACCESSION in errors[0]
