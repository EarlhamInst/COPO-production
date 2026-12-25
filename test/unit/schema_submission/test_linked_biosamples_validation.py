'''Unit tests for checking BioSample accessions that a profile links rather than owns.

A manifest's BioSample accessions are checked against the profile's COPO
samples. An EDP batch of samples already registered with ENA has none: its
BioSamples are linked to the batch instead. They are accepted like the
profile's own samples, without looking them up in ENA again, and the taxon ID
and scientific name given for them must match.

To execute these tests, run: $ pytest test/unit/schema_submission/test_linked_biosamples_validation.py
'''

from unittest import mock

import pandas as pd
from bson import ObjectId

from src.apps.copo_schema_submission.utils.validator import schema_validators
from src.apps.copo_schema_submission.utils.validator.schema_validators import (
    IncorrectValueValidator,
)

PROFILE_ID = str(ObjectId())
PROFILE = {
    '_id': ObjectId(PROFILE_ID),
    'type': 'ei_edp',
    'sample_batches': [
        {
            'batch_id': 'b1',
            'no_of_samples': 2,
            'samples_source': 'existing',
            'linked_samples': [
                {
                    'biosampleAccession': 'SAMEA1',
                    'sample_name': 'leaf1',
                    'taxon_id': '4565',
                    'scientific_name': 'Triticum aestivum',
                    'source': 'ena',
                }
            ],
        }
    ],
}
SCHEMA = {
    'biosampleAccession': {
        'term_name': 'biosampleAccession',
        'term_label': 'Biosample Accession',
        'term_type': 'BIOSAMPLEACCESSION_FIELD',
    },
    'taxon_id': {
        'term_name': 'taxon_id',
        'term_label': 'NCBI Taxon ID',
        'term_type': 'BIOSAMPLEACCESSION_EXT_FIELD',
    },
}


def validate(rows):
    validator = IncorrectValueValidator(
        profile_id=PROFILE_ID,
        fields=[],
        data=pd.DataFrame(rows),
        errors=[],
        warnings=[],
        flag=True,
        schema=SCHEMA,
        component='sample',
    )
    with mock.patch.object(
        schema_validators, 'Sample'
    ) as sample, mock.patch.object(
        schema_validators, 'Profile'
    ) as profile, mock.patch.object(schema_validators, 'get_public_sample') as get_public_sample:
        sample.return_value.get_all_records_columns.return_value = []
        profile.return_value.get_record.return_value = PROFILE
        errors, _, flag, _ = validator.validate()
    return errors, flag, get_public_sample


def test_a_linked_biosample_used_by_several_lims_samples_is_accepted():
    errors, flag, get_public_sample = validate(
        [
            {'biosampleAccession': 'SAMEA1', 'taxon_id': '4565'},
            {'biosampleAccession': 'SAMEA1', 'taxon_id': '4565'},
        ]
    )

    assert errors == []
    assert flag is True
    get_public_sample.assert_not_called()


def test_the_taxon_id_of_a_linked_biosample_must_match():
    errors, flag, _ = validate([{'biosampleAccession': 'SAMEA1', 'taxon_id': '9606'}])

    assert flag is False
    assert len(errors) == 1
    assert 'SAMEA1' in errors[0]
