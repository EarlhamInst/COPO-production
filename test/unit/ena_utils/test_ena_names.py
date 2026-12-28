'''Unit tests for the names given to assemblies and sequencing annotations.
Both must be unique when several profiles submit from the same Webin account
and assembly names must fit ENA's length limit.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_names.py
'''

import re
from unittest import mock

import pandas as pd
import pytest
from bson import ObjectId

from common.repositories.ena import submission
from common.repositories.ena.annotation_files import get_annotation_id_from_alias
from common.repositories.ena.assembly_files import (
    ENA_ASSEMBLY_NAME_MAX_LENGTH,
    get_ena_assembly_name,
)

LONG_NAME = 'Salvelinus alpinus genome assembly'
SUBMISSION_ID = str(ObjectId())


def assembly_name(name, submission_id=SUBMISSION_ID):
    return get_ena_assembly_name('STUDY001', 'ASSEM001', name, submission_id)


def annotation_alias(submission_id=SUBMISSION_ID, accession='', registered=()):
    helper = submission.EnaSubmissionHelper.__new__(submission.EnaSubmissionHelper)
    helper.submission_id = submission_id
    annotation = {
        'study_id': 'STUDY001',
        'sequencing_annotation_id': 'SEQANN001',
        'sequencing_annotation_title': 'title',
        'sequencing_annotation_description': 'description',
        'study_accession': 'PRJEB1',
        'biosampleAccession': 'SAMEA1',
        'accession_ena': accession,
    }
    with mock.patch.object(submission, 'Submission') as da:
        da.return_value.get_collection_handle.return_value.find_one.return_value = {
            'accessions': {'sequencing_annotation': {'accession': list(registered)}}
        }
        return helper._build_analysis_dom(annotation, [], [], pd.DataFrame()).get(
            'alias'
        )


def test_a_name_that_fits_is_kept_whole_before_the_code():
    # 9 characters are for the code and the underscore before it
    name = 'x' * (ENA_ASSEMBLY_NAME_MAX_LENGTH - len('STUDY001_ASSEM001_') - 9)

    result = assembly_name(name)

    assert re.fullmatch(f'STUDY001_ASSEM001_{name}_[0-9a-f]{{8}}', result)
    assert len(result) == ENA_ASSEMBLY_NAME_MAX_LENGTH


@pytest.mark.parametrize('name', ['my_assembly', LONG_NAME])
def test_the_same_assembly_in_two_submissions_has_different_names(name):
    assert assembly_name(name) != assembly_name(name, str(ObjectId()))


@pytest.mark.parametrize('name', [LONG_NAME, 'x' * 33, 'x' * 500])
def test_a_long_name_is_shortened_to_the_limit(name):
    result = assembly_name(name)

    assert len(result) <= ENA_ASSEMBLY_NAME_MAX_LENGTH
    assert result.startswith('STUDY001_ASSEM001_')
    assert result == assembly_name(name)


def test_long_names_with_the_same_start_stay_different():
    assert assembly_name(f'{LONG_NAME} 1') != assembly_name(f'{LONG_NAME} 2')


def test_the_same_annotation_in_two_submissions_has_different_aliases():
    first, second = annotation_alias(), annotation_alias(str(ObjectId()))

    assert first == f'{SUBMISSION_ID}:STUDY001:SEQANN001'
    assert first != second


@pytest.mark.parametrize(
    'alias', ['STUDY001:SEQANN001', f'{SUBMISSION_ID}:STUDY001:SEQANN001']
)
def test_a_registered_annotation_keeps_its_alias(alias):
    registered = [
        {'accession': 'ERZ1', 'alias': 'other'},
        {'accession': 'ERZ2', 'alias': alias},
    ]

    assert annotation_alias(accession='ERZ2', registered=registered) == alias


def test_a_registered_annotation_without_a_saved_alias_uses_the_old_format():
    assert annotation_alias(accession='ERZ2') == 'STUDY001:SEQANN001'


@pytest.mark.parametrize(
    'alias', ['STUDY001:SEQANN001', f'{SUBMISSION_ID}:STUDY001:SEQANN001']
)
def test_the_annotation_id_is_read_from_both_alias_formats(alias):
    assert get_annotation_id_from_alias(alias) == 'SEQANN001'
