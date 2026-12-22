'''Unit tests for how EnaSubmissionHelper loads its submission record: it reads
the record only when the submission id is a valid MongoDB ObjectId, so a helper
built with any other id (as some tests do) doesn't crash.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_submission_helper.py
'''

from unittest import mock

import pytest
from bson import ObjectId

from common.repositories.ena import submission


@pytest.fixture
def collection():
    with mock.patch.object(submission, 'Profile'), mock.patch.object(
        submission, 'get_submission_handle'
    ) as handle:
        yield handle.return_value


@pytest.mark.parametrize('submission_id', ['sub1', '', 'not-an-object-id'])
def test_an_invalid_submission_id_skips_the_lookup(collection, submission_id):
    helper = submission.EnaSubmissionHelper(
        submission_id=submission_id, profile_id='p1'
    )

    collection.find_one.assert_not_called()
    assert helper.submission_id == submission_id
    assert helper.profile_id == 'p1'


def test_a_valid_submission_id_loads_the_submission(collection):
    submission_id = str(ObjectId())
    collection.find_one.return_value = {
        'profile_id': 'p2',
        'bundle': ['d1'],
        'project_release_date': '2026-01-01',
    }

    helper = submission.EnaSubmissionHelper(submission_id=submission_id)

    collection.find_one.assert_called_once()
    assert collection.find_one.call_args.args[0] == {'_id': ObjectId(submission_id)}
    assert helper.profile_id == 'p2'
    assert helper.bundle == ['d1']
    assert helper.project_release_date == '2026-01-01'
