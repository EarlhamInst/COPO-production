'''Unit tests for releasing a study (project) at ENA, in the four places that do it:
EnaSubmissionHelper.release_study (single-cell), the profile page's release_study
view, and EnaReads.process_study_release and EnaReads.release_study (reads).

All of them build the RELEASE XML with build_release_xml and post it to ENA.

To execute these tests, run: $ pytest test/unit/ena_utils/test_study_release.py
'''

import json
from unittest import mock

import pytest
from bson import ObjectId
from lxml import etree

from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import submission
from src.apps.copo_profile import views as profile_views
from src.apps.copo_read_submission.utils import ena_read_submission

ACCESSION = 'PRJEB12345'
RECEIPT_OK = '<RECEIPT success="true"/>'
RECEIPT_REJECTED = '<RECEIPT success="false"><MESSAGES><ERROR>Study is locked</ERROR></MESSAGES></RECEIPT>'
PRIVATE = [{'report': {'releaseStatus': 'PRIVATE'}}]
PUBLIC = [{'report': {'releaseStatus': 'PUBLIC', 'firstPublic': '2024-05-01T10:00:00'}}]


def released_accession(xml):
    # The target of the RELEASE action in a posted SUBMISSION XML
    root = etree.fromstring(xml)
    return [r.get('target') for r in root.findall('./ACTIONS/ACTION/RELEASE')]


# --- EnaSubmissionHelper.release_study (single-cell) ---


@pytest.fixture
def helper():
    obj = submission.EnaSubmissionHelper.__new__(submission.EnaSubmissionHelper)
    obj.user_token = 'Webin-1'
    obj.pass_word = 'secret'
    obj.submission_id = 'sub1'
    obj.profile_id = 'p1'
    with mock.patch.object(obj, 'logging_info'), mock.patch.object(
        obj, 'logging_error'
    ), mock.patch.object(submission, 'logger'), mock.patch.object(
        submission, 'SchemaRecords'
    ) as records, mock.patch.object(
        submission, 'get_study_status'
    ) as study_status, mock.patch.object(
        submission.ena_requests, 'post_submission_xml'
    ) as post:
        obj.records, obj.study_status, obj.post = records, study_status, post
        yield obj


def singlecell(accession=ACCESSION):
    return {
        '_id': 'sc1',
        'components': {'study': [{'study_id': 'S1', 'accession_ena': accession}]},
    }


def test_singlecell_study_is_released_with_the_release_xml(helper):
    helper.study_status.return_value = PRIVATE
    helper.post.return_value = mock.Mock(text=RECEIPT_OK)

    result = helper.release_study(singlecell())

    assert result['status'] == 'success'
    url, user, password, xml = helper.post.call_args.args
    assert (url, user, password) == (submission.ena_service, 'Webin-1', 'secret')
    assert released_accession(xml) == [ACCESSION]
    status = helper.records.return_value.update_component_status.call_args.kwargs
    assert status['status_column_value']['state'] == 'PUBLIC'
    assert status['identifier_value'] == 'S1'


def test_singlecell_study_without_an_accession_is_not_released(helper):
    result = helper.release_study(singlecell(accession=''))

    assert result['status'] == 'error'
    assert 'Study accession not found' in result['message']
    helper.post.assert_not_called()


def test_singlecell_study_with_unknown_status_is_not_released(helper):
    helper.study_status.return_value = []

    result = helper.release_study(singlecell())

    assert 'Cannot determine project release status' in result['message']
    helper.post.assert_not_called()


def test_singlecell_study_that_is_already_public_is_only_recorded(helper):
    helper.study_status.return_value = PUBLIC

    result = helper.release_study(singlecell())

    assert 'already released' in result['message']
    helper.post.assert_not_called()
    status = helper.records.return_value.update_component_status.call_args.kwargs
    assert status['status_column_value']['release_date'].year == 2024


def test_singlecell_release_rejected_by_ena_is_reported(helper):
    helper.study_status.return_value = PRIVATE
    helper.post.return_value = mock.Mock(text=RECEIPT_REJECTED)

    result = helper.release_study(singlecell())

    assert result['status'] == 'error'
    assert 'Study is locked' in result['message']
    helper.records.return_value.update_component_status.assert_not_called()


def test_singlecell_release_when_ena_cannot_be_reached(helper):
    helper.study_status.return_value = PRIVATE
    helper.post.side_effect = ConnectionError('refused')

    result = helper.release_study(singlecell())

    assert result['status'] == 'error'
    assert 'API call error' in result['message']


# --- The profile page's release_study view ---


@pytest.fixture
def profile_release():
    submission_record = {
        '_id': 'sub1',
        'accessions': {'project': [{'accession': ACCESSION}]},
        'ena_accounts': {ACCESSION: ena_accounts.account_of(None)},
    }
    with mock.patch.object(
        profile_views, 'Submission'
    ) as submission_da, mock.patch.object(
        profile_views, 'get_study_status'
    ) as study_status, mock.patch.object(
        profile_views.ena_requests, 'post_submission_xml'
    ) as post, mock.patch.object(
        profile_views, 'logger'
    ), mock.patch.object(
        profile_views,
        'get_env',
        side_effect=lambda key: {
            'ENA_SERVICE': 'https://ena.example.org/submit',
            'WEBIN_USER': 'Webin-1@webin.ebi.ac.uk',
            'WEBIN_USER_PASSWORD': 'secret',
        }[key],
    ):
        submission_da.return_value.execute_query.return_value = [submission_record]

        def run():
            # The view is wrapped by @login_required
            return profile_views.release_study.__wrapped__(mock.Mock(), 'p1')

        run.study_status, run.post, run.submission_da = (
            study_status,
            post,
            submission_da,
        )
        yield run


def test_profile_study_is_released_with_the_release_xml(profile_release):
    profile_release.study_status.return_value = PRIVATE
    profile_release.post.return_value = mock.Mock(text=RECEIPT_OK)

    response = profile_release()

    assert response.status_code == 200
    assert 'study_release_date' in json.loads(response.content)
    url, user, password, xml = profile_release.post.call_args.args
    assert (url, user, password) == (
        'https://ena.example.org/submit',
        'Webin-1',
        'secret',
    )
    assert released_accession(xml) == [ACCESSION]
    update = (
        profile_release.submission_da.return_value.get_collection_handle.return_value.update_one
    )
    assert (
        update.call_args.args[1]['$set']['accessions.project'][0]['status'] == 'PUBLIC'
    )


def test_profile_study_that_is_already_public_is_only_recorded(profile_release):
    profile_release.study_status.return_value = PUBLIC

    response = profile_release()

    assert json.loads(response.content) == {
        'study_release_date': 'Wed, 01 May 2024 10:00'
    }
    profile_release.post.assert_not_called()


def test_profile_release_rejected_by_ena_is_a_bad_request(profile_release):
    profile_release.study_status.return_value = PRIVATE
    profile_release.post.return_value = mock.Mock(text=RECEIPT_REJECTED)

    response = profile_release()

    assert response.status_code == 400
    assert b'Study is locked' in response.content


def test_profile_release_when_ena_cannot_be_reached(profile_release):
    profile_release.study_status.return_value = PRIVATE
    profile_release.post.side_effect = ConnectionError('refused')

    response = profile_release()

    assert response.status_code == 400
    assert b'API call error' in response.content


# --- EnaReads (reads) ---


SUBMISSION_ID = str(ObjectId())


@pytest.fixture
def reads():
    obj = ena_read_submission.EnaReads.__new__(ena_read_submission.EnaReads)
    obj.submission_id = SUBMISSION_ID
    obj.profile_id = 'p1'
    obj.ena_service = 'https://ena.example.org/submit'
    obj.user_token = 'Webin-1'
    obj.pass_word = 'secret'
    written = {}

    def write_xml_file(xml_object=None, file_name=str(), **kwargs):
        written[file_name] = etree.tostring(xml_object)
        return dict(status=True, value=f'/tmp/{file_name}')

    helper = mock.Mock()
    helper.get_study_accessions.return_value = [{'accession': ACCESSION}]
    helper.get_study_release.return_value = None  # no release date set
    helper.collection_handle.find_one.side_effect = lambda *a, **k: {
        '_id': ObjectId(SUBMISSION_ID),
        'accessions': {'project': [{'accession': ACCESSION}]},
        'ena_accounts': {ACCESSION: ena_accounts.account_of(None)},
    }
    with mock.patch.object(
        ena_read_submission, 'EnaSubmissionHelper', return_value=helper
    ), mock.patch.object(
        ena_read_submission, 'get_study_status'
    ) as study_status, mock.patch.object(
        ena_read_submission.ena_requests, 'post_xml_files'
    ) as post, mock.patch.object(
        ena_read_submission, 'update_submission_status'
    ), mock.patch.object(
        ena_read_submission, 'notify_read_status'
    ), mock.patch.object(
        ena_read_submission, 'logger'
    ), mock.patch.object(
        obj, 'create_submission_location', return_value='/tmp'
    ), mock.patch.object(
        obj, 'write_xml_file', side_effect=write_xml_file
    ), mock.patch.object(
        obj, 'set_embargo_message'
    ):
        obj.helper, obj.study_status, obj.post, obj.written = (
            helper,
            study_status,
            post,
            written,
        )
        yield obj


def test_reads_study_is_released_when_forced(reads):
    reads.study_status.return_value = PRIVATE
    reads.post.return_value = mock.Mock(content=RECEIPT_OK.encode())

    result = reads.process_study_release(force_release=True)

    assert result == dict(status=True, value='', message='Project release successful.')
    assert released_accession(reads.written['submission_modify.xml']) == [ACCESSION]
    url, user, password, files = reads.post.call_args.args
    assert (url, user, password) == (
        'https://ena.example.org/submit',
        'Webin-1',
        'secret',
    )
    assert files == {'SUBMISSION': '/tmp/submission_modify.xml'}
    saved = reads.helper.collection_handle.update_one.call_args.args[1]['$set']
    assert saved['accessions']['project'][0]['status'] == 'PUBLIC'


def test_reads_study_under_embargo_is_not_released(reads):
    reads.study_status.return_value = PRIVATE
    reads.helper.get_study_release.return_value = {'in_the_past': False}

    reads.process_study_release()

    reads.post.assert_not_called()


def test_reads_study_that_is_already_public_is_only_recorded(reads):
    reads.study_status.return_value = PUBLIC

    result = reads.process_study_release(force_release=True)

    assert result['message'] == 'Project is already public.'
    reads.post.assert_not_called()


def test_reads_release_rejected_by_ena_is_reported(reads):
    reads.study_status.return_value = PRIVATE
    reads.post.return_value = mock.Mock(content=RECEIPT_REJECTED.encode())

    result = reads.process_study_release(force_release=True)

    assert result['status'] is False
    assert 'Study is locked' in result['message']


def test_reads_release_study_posts_the_release_xml(reads):
    reads.post.return_value = mock.Mock(content=RECEIPT_OK.encode())

    result = reads.release_study()

    assert result['status'] is True
    assert released_accession(reads.written['submission_modify.xml']) == [ACCESSION]
    assert reads.post.call_args.args[3] == {'SUBMISSION': '/tmp/submission_modify.xml'}


def test_reads_release_study_rejected_by_ena_is_reported(reads):
    reads.post.return_value = mock.Mock(content=RECEIPT_REJECTED.encode())

    result = reads.release_study()

    assert result['status'] is False
    assert 'Study is locked' in result['message']
