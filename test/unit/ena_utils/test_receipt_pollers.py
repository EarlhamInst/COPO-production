'''Unit tests for the three pollers of async ENA submissions, which share
receipts.poll_receipt: DToL samples, sequence annotations and single-cell
analyses. ENA's poll response is mocked; each app's receipt handler is mocked
too, so these tests cover what each poller does with the result.

To execute these tests, run: $ pytest test/unit/ena_utils/test_receipt_pollers.py
'''

from unittest import mock

import pytest
from bson import ObjectId

from common.repositories.ena import receipts
from src.apps.copo_dtol_submission.utils import Dtol_Submission as dtol
from src.apps.copo_schema_submission.utils import ena_submission as analysis
from src.apps.copo_seq_annotation_submission.utils import EnaAnnotation as annotation

HREF = 'https://ena.example.org/submit/poll/1'
RECEIPT = '<RECEIPT success="true"/>'


def poll_response(status_code, text=RECEIPT):
    return mock.Mock(status_code=status_code, text=text, content=text.encode())


@pytest.fixture
def ena_poll():
    '''ENA's answer to the poll request.'''
    with mock.patch.object(receipts, 'poll') as poll, mock.patch.object(
        receipts, 'logger'
    ):
        yield poll


# --- DToL samples ---


SAMPLE_ID = str(ObjectId())


@pytest.fixture
def dtol_poll(ena_poll):
    sub = {
        '_id': 'sub1',
        'profile_id': 'p1',
        'submission': [{'href': HREF, 'id': 'ena-sub-1', 'sample_ids': [SAMPLE_ID]}],
    }
    with mock.patch.object(dtol, 'Submission') as submission_da, mock.patch.object(
        dtol, 'Sample'
    ) as sample_da, mock.patch.object(dtol, 'Profile') as profile_da, mock.patch.object(
        dtol, 'Email'
    ) as email, mock.patch.object(
        dtol, 'notify_frontend'
    ) as notify, mock.patch.object(
        dtol, 'handle_submit_receipt'
    ) as handle_receipt, mock.patch.object(
        dtol, 'logger'
    ):
        submission_da.return_value.get_async_submission.return_value = [sub]
        sample_da.return_value.get_collection_handle.return_value.distinct.return_value = [
            'SPEC1'
        ]
        profile_da.return_value.get_record.return_value = {'_id': 'p1'}

        def run():
            dtol.poll_asyn_ena_submission()

        run.ena_poll, run.submission_da, run.notify = (
            ena_poll,
            submission_da.return_value,
            notify,
        )
        run.handle_receipt, run.email = handle_receipt, email
        yield run


def notified(notify, action):
    return [
        c.kwargs['msg'] for c in notify.call_args_list if c.kwargs['action'] == action
    ]


def test_dtol_pending_submission_is_left_for_the_next_poll(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(202)

    dtol_poll()

    dtol_poll.handle_receipt.assert_not_called()
    dtol_poll.notify.assert_not_called()


def test_dtol_poll_asks_for_the_xml_receipt(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(202)

    dtol_poll()

    href, user, password = dtol_poll.ena_poll.call_args.args
    assert href == HREF
    assert (user, password) == (dtol.user_token, dtol.pass_word)
    assert dtol_poll.ena_poll.call_args.kwargs['accept'] == 'application/xml'


def test_dtol_accepted_samples_are_marked_processed(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(200)
    dtol_poll.handle_receipt.return_value = {
        'status': 'ok',
        'submission_accession': 'ERA1',
    }

    dtol_poll()

    assert dtol_poll.handle_receipt.call_args.args[1] == 'sub1'
    dtol_poll.submission_da.dtol_sample_processed.assert_called_once_with(
        sub_id='sub1', submission_id='ena-sub-1'
    )
    dtol_poll.submission_da.update_dtol_specimen_for_bioimage_tosend.assert_called_once_with(
        'sub1', ['SPEC1']
    )
    dtol_poll.email.return_value.notify_sample_accepted_after_approval.assert_called_once()
    assert any('ERA1' in msg for msg in notified(dtol_poll.notify, 'info'))


def test_dtol_rejected_samples_are_marked_rejected(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(200)
    dtol_poll.handle_receipt.return_value = {'status': 'error', 'msg': 'Invalid taxon'}

    dtol_poll()

    dtol_poll.submission_da.dtol_sample_rejected.assert_called_once_with(
        sub_id='sub1', sam_ids=[], submission_id='ena-sub-1'
    )
    assert any('Invalid taxon' in msg for msg in notified(dtol_poll.notify, 'error'))


def test_dtol_receipt_without_accessions_is_reported(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(200)
    dtol_poll.handle_receipt.return_value = {}

    dtol_poll()

    assert notified(dtol_poll.notify, 'info') == [
        'Error creating sample: No accessions were found'
    ]
    dtol_poll.submission_da.dtol_sample_processed.assert_not_called()


@pytest.mark.parametrize(
    'response, expected',
    [
        (poll_response(200, text='not xml'), 'Unrecognised response from ENA'),
        (poll_response(500, text='down'), 'ENA returned HTTP 500'),
    ],
    ids=['unparsable_receipt', 'http_error'],
)
def test_dtol_poll_errors_are_shown_to_the_user(dtol_poll, response, expected):
    dtol_poll.ena_poll.return_value = response

    dtol_poll()

    assert any(expected in msg for msg in notified(dtol_poll.notify, 'error'))
    dtol_poll.submission_da.dtol_sample_processed.assert_not_called()


def test_dtol_receipt_handler_failure_is_shown_to_the_user(dtol_poll):
    dtol_poll.ena_poll.return_value = poll_response(200)
    dtol_poll.handle_receipt.side_effect = KeyError('accession')

    dtol_poll()

    assert any(HREF in msg for msg in notified(dtol_poll.notify, 'error'))


# --- Sequence annotations ---


@pytest.fixture
def annotation_poll(ena_poll):
    sub = {
        '_id': 'sub1',
        'profile_id': 'p1',
        'seq_annotation_submission': [{'href': HREF, 'id': 'ena-sub-1'}],
    }
    with mock.patch.object(
        annotation, 'Submission'
    ) as submission_da, mock.patch.object(
        annotation, 'notify_annotation_status'
    ) as notify, mock.patch.object(
        annotation, 'handle_submit_receipt'
    ) as handle_receipt, mock.patch.object(
        annotation, 'htags'
    ), mock.patch.object(
        annotation, 'SequenceAnnotation'
    ), mock.patch.object(
        annotation, 'generate_additional_columns'
    ), mock.patch.object(
        annotation, 'logger'
    ):
        submission_da.return_value.get_async_seq_annotation_submission.return_value = [
            sub
        ]

        def run():
            annotation.poll_asyn_seq_annotation_submission_receipt()

        run.ena_poll, run.submission_da, run.notify = (
            ena_poll,
            submission_da.return_value,
            notify,
        )
        run.handle_receipt = handle_receipt
        yield run


def test_annotation_pending_submission_is_left_for_the_next_poll(annotation_poll):
    annotation_poll.ena_poll.return_value = poll_response(202)

    annotation_poll()

    annotation_poll.handle_receipt.assert_not_called()
    annotation_poll.notify.assert_not_called()


def test_annotation_accepted_submission_is_shown_to_the_user(annotation_poll):
    annotation_poll.ena_poll.return_value = poll_response(200)
    annotation_poll.handle_receipt.return_value = {
        'status': 'ok',
        'accession': [{'accession': 'ERZ1'}, {'accession': 'ERZ2'}],
    }

    annotation_poll()

    sub, _, seq_annotation_sub_id = annotation_poll.handle_receipt.call_args.args
    assert (sub['_id'], seq_annotation_sub_id) == ('sub1', 'ena-sub-1')
    assert any('ERZ1,ERZ2' in msg for msg in notified(annotation_poll.notify, 'info'))


def test_annotation_rejected_submission_is_cleared(annotation_poll):
    annotation_poll.ena_poll.return_value = poll_response(200)
    annotation_poll.handle_receipt.return_value = {'status': 'error', 'msg': 'Bad GFF3'}

    annotation_poll()

    assert any('Bad GFF3' in msg for msg in notified(annotation_poll.notify, 'error'))
    annotation_poll.submission_da.update_seq_annotation_submission.assert_called_once_with(
        sub_id='sub1', submission_id='ena-sub-1'
    )


def test_annotation_unparsable_receipt_is_shown_to_the_user(annotation_poll):
    annotation_poll.ena_poll.return_value = poll_response(200, text='not xml')

    annotation_poll()

    assert any(
        'Unrecognised response from ENA' in msg
        for msg in notified(annotation_poll.notify, 'error')
    )


def test_annotation_http_error_is_left_for_the_next_poll(annotation_poll):
    # As before the refactor, only the DToL poller tells the user about these
    annotation_poll.ena_poll.return_value = poll_response(500, text='down')

    annotation_poll()

    annotation_poll.notify.assert_not_called()


# --- Single-cell analyses ---


@pytest.fixture
def analysis_poll(ena_poll):
    sub = {
        '_id': 'sub1',
        'profile_id': 'p1',
        'analysis_submission': [{'href': HREF, 'id': 'ena-sub-1'}],
    }
    with mock.patch.object(analysis, 'Submission') as submission_da, mock.patch.object(
        analysis, '_resolve_submitter_credentials', return_value=None
    ) as credentials, mock.patch.object(
        analysis, 'EnaSubmissionHelper'
    ) as helper, mock.patch.object(
        analysis, '_handle_submit_receipt'
    ) as handle_receipt, mock.patch.object(
        analysis, 'logger'
    ):
        submission_da.return_value.get_async_analysis_submission.return_value = [sub]

        def run():
            analysis.poll_asyn_analysis_submission_receipt()

        run.ena_poll, run.submission_da, run.credentials = (
            ena_poll,
            submission_da.return_value,
            credentials,
        )
        run.helper, run.handle_receipt = helper.return_value, handle_receipt
        yield run


def pulled(analysis_poll):
    update = analysis_poll.submission_da.get_collection_handle.return_value.update_one
    return [c.args[1] for c in update.call_args_list]


def test_analysis_poll_uses_copos_login_for_legacy_submissions(analysis_poll):
    analysis_poll.ena_poll.return_value = poll_response(202)

    analysis_poll()

    assert analysis_poll.ena_poll.call_args.args == (
        HREF,
        analysis.user_token,
        analysis.pass_word,
    )
    assert pulled(analysis_poll) == []


def test_analysis_poll_uses_the_submitters_login(analysis_poll):
    analysis_poll.credentials.return_value = {
        'user_token': 'Webin-9',
        'password': 'pw9',
    }
    analysis_poll.ena_poll.return_value = poll_response(202)

    analysis_poll()

    assert analysis_poll.ena_poll.call_args.args == (HREF, 'Webin-9', 'pw9')


@pytest.mark.parametrize(
    'accessions, log',
    [
        ({'status': 'success'}, 'logging_info'),
        ({'status': 'error', 'msg': 'Bad study'}, 'logging_error'),
    ],
    ids=['accepted', 'rejected'],
)
def test_analysis_finished_submission_is_reported_and_removed(
    analysis_poll, accessions, log
):
    analysis_poll.ena_poll.return_value = poll_response(200)
    analysis_poll.handle_receipt.return_value = accessions

    analysis_poll()

    assert (
        analysis_poll.handle_receipt.call_args.kwargs['analysis_sub']['id']
        == 'ena-sub-1'
    )
    getattr(analysis_poll.helper, log).assert_called_once()
    assert pulled(analysis_poll) == [
        {'$pull': {'analysis_submission': {'id': 'ena-sub-1'}}}
    ]


def test_analysis_receipt_without_accessions_is_kept(analysis_poll):
    analysis_poll.ena_poll.return_value = poll_response(200)
    analysis_poll.handle_receipt.return_value = None

    analysis_poll()

    assert 'No accessions found' in analysis_poll.helper.logging_error.call_args.args[0]
    assert pulled(analysis_poll) == []


def test_analysis_unparsable_receipt_is_logged_as_a_submission_error(analysis_poll):
    analysis_poll.ena_poll.return_value = poll_response(200, text='not xml')

    analysis_poll()

    assert (
        'Unrecognised response from ENA'
        in analysis_poll.helper.logging_error.call_args.args[0]
    )
    assert pulled(analysis_poll) == []
