'''Unit tests for how the apps send submissions to ENA through the shared helpers
in common/repositories/ena/: async WEBIN XML posts (single-cell analyses,
sequence annotations, DToL samples), DToL's sample and study XML posts and its
registered-sample lookup, and the Webin-CLI runs for barcoding sequences and
assemblies.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_submit_calls.py
'''

import json
from unittest import mock

import pytest

from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import submission
from src.apps.copo_assembly_submission.utils import ena_assembly
from src.apps.copo_barcoding_submission.utils import ena_tagged_sequence as tagged_seq
from src.apps.copo_dtol_submission.utils import dtol_submission as dtol
from src.apps.copo_seq_annotation_submission.utils import ena_annotation as annotation

# COPO's ENA Webin credentials
DEFAULT_ENA_WEBIN_ACCOUNT = ena_accounts.account_of(None)
ASYNC_RECEIPT = json.dumps(
    {
        'submissionId': 'ERA-SUBMIT-1',
        '_links': {'poll': {'href': 'https://ena.example.org/poll/1'}},
    }
)


def webin_xml_response(status_code=200, text=ASYNC_RECEIPT):
    return mock.Mock(status_code=status_code, text=text)


# --- Single-cell analyses: EnaSubmissionHelper._submit_ena_v2 ---


@pytest.fixture
def helper():
    obj = submission.EnaSubmissionHelper.__new__(submission.EnaSubmissionHelper)
    obj.user_token, obj.pass_word, obj.submission_id, obj.profile_id = (
        'Webin-1',
        'secret',
        'sub1',
        'p1',
    )
    with mock.patch.object(obj, 'logging_debug'), mock.patch.object(
        obj, 'logging_error'
    ), mock.patch.object(submission, 'logger'), mock.patch.object(
        submission.ena_requests, 'post_webin_xml'
    ) as post, mock.patch.object(
        submission, 'Submission'
    ) as submission_da:
        obj.post, obj.submission_da = post, submission_da.return_value
        yield obj


def submit_analysis(helper):
    return helper._submit_ena_v2(
        submission.ET.Element('SUBMISSION'),
        submission.ET.Element('ANALYSIS_SET'),
        'S1',
        ['a1', 'a2'],
        'sequencing_annotation',
    )


def test_analysis_xml_is_posted_and_the_async_receipt_saved(helper):
    helper.post.return_value = webin_xml_response()

    submit_analysis(helper)

    url, user, password, xml = helper.post.call_args.args
    assert (url, user, password) == (
        submission.ena_v2_service_async,
        'Webin-1',
        'secret',
    )
    assert xml.startswith(b"<?xml") or b'<WEBIN>' in xml
    assert b'<SUBMISSION />' in xml and b'<ANALYSIS_SET />' in xml
    sub_id, analysis_submission = (
        helper.submission_da.update_analysis_submission_async.call_args.args
    )
    assert sub_id == 'sub1'
    assert analysis_submission == {
        'id': 'ERA-SUBMIT-1',
        'component': 'sequencing_annotation',
        'analysis_ids': ['a1', 'a2'],
        'href': 'https://ena.example.org/poll/1',
        'study_id': 'S1',
        'ena_account': DEFAULT_ENA_WEBIN_ACCOUNT,
    }


@pytest.mark.parametrize(
    'outcome, expected',
    [
        (webin_xml_response(status_code=401, text='Unauthorized'), 'API call error'),
        (ConnectionError('refused'), 'API call error'),
        (webin_xml_response(text='not json'), 'API call error'),
    ],
    ids=['http_error', 'unreachable', 'bad_receipt'],
)
def test_analysis_xml_post_failure_is_a_submission_error(helper, outcome, expected):
    if isinstance(outcome, Exception):
        helper.post.side_effect = outcome
    else:
        helper.post.return_value = outcome

    submit_analysis(helper)

    assert expected in helper.logging_error.call_args.args[0]
    helper.submission_da.update_analysis_submission_async.assert_not_called()


# --- Sequence annotations: submit_ena_dtol_v2 ---


@pytest.fixture
def annotation_submit():
    with mock.patch.object(
        annotation.ena_requests, 'post_webin_xml'
    ) as post, mock.patch.object(
        annotation, 'Submission'
    ) as submission_da, mock.patch.object(
        annotation, 'notify_annotation_status'
    ) as notify, mock.patch.object(
        annotation, 'reset_seq_annotation_submission_status'
    ) as reset, mock.patch.object(
        annotation, 'logger'
    ), mock.patch(
        'builtins.print'
    ):

        def run():
            return annotation.submit_ena_dtol_v2(
                annotation.ET.Element('SUBMISSION'),
                annotation.ET.Element('ANALYSIS_SET'),
                {'_id': 'sub1', 'profile_id': 'p1'},
                ['sa1'],
            )

        run.post, run.submission_da, run.notify, run.reset = (
            post,
            submission_da.return_value,
            notify,
            reset,
        )
        yield run


def test_annotation_xml_is_posted_and_the_async_receipt_saved(annotation_submit):
    annotation_submit.post.return_value = webin_xml_response()

    annotation_submit()

    url, user, password, _ = annotation_submit.post.call_args.args
    assert (url, user, password) == (
        annotation.ena_v2_service_async,
        annotation.user_token,
        annotation.pass_word,
    )
    annotation_submit.submission_da.update_seq_annotation_submission_async.assert_called_once_with(
        'sub1',
        'https://ena.example.org/poll/1',
        ['sa1'],
        'ERA-SUBMIT-1',
        ena_account=DEFAULT_ENA_WEBIN_ACCOUNT,
    )


@pytest.mark.parametrize(
    'outcome',
    [webin_xml_response(status_code=500, text='down'), ConnectionError('refused')],
    ids=['http_error', 'unreachable'],
)
def test_annotation_xml_post_failure_resets_the_submission(annotation_submit, outcome):
    if isinstance(outcome, Exception):
        annotation_submit.post.side_effect = outcome
    else:
        annotation_submit.post.return_value = outcome

    annotation_submit()

    annotation_submit.reset.assert_called_once_with('sub1')
    assert annotation_submit.notify.call_args.kwargs['action'] == 'error'


# --- DToL samples ---


SUBMISSION_XML = (
    '<SUBMISSION alias="s1"><ACTIONS><ACTION><ADD/></ACTION></ACTIONS></SUBMISSION>'
)
SAMPLE_XML = '<SAMPLE_SET><SAMPLE alias="a1"/></SAMPLE_SET>'


@pytest.fixture
def dtol_files(tmp_path, monkeypatch):
    # The DToL code reads and writes its XML files in the working directory
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'submission_X.xml').write_text(SUBMISSION_XML)
    (tmp_path / 'bundle_X.xml').write_text(SAMPLE_XML)
    with mock.patch.object(dtol, 'logger'), mock.patch('builtins.print'):
        yield tmp_path


def test_dtol_async_sample_submission_saves_the_poll_url(dtol_files):
    posted = {}

    def post_webin_xml(url, user, password, xml_file):
        posted.update(name=xml_file.name, xml=xml_file.read())
        return webin_xml_response()

    with mock.patch.object(
        dtol.ena_requests, 'post_webin_xml', side_effect=post_webin_xml
    ) as post, mock.patch.object(dtol, 'Submission') as submission_da:
        dtol.submit_biosample_v2('X', mock.Mock(), 'sub1', ['s1'], async_send=True)

    url, user, password, _ = post.call_args.args
    assert (url, user, password) == (
        dtol.ena_v2_service_async,
        dtol.user_token,
        dtol.pass_word,
    )
    assert posted['name'] == 'filesubmission_X.xml'
    assert '<WEBIN>' in posted['xml'] and 'alias="a1"' in posted['xml']
    submission_da.return_value.update_submission_async.assert_called_once_with(
        'sub1',
        'https://ena.example.org/poll/1',
        ['s1'],
        'ERA-SUBMIT-1',
        ena_account=DEFAULT_ENA_WEBIN_ACCOUNT,
    )


def test_dtol_sync_sample_submission_handles_the_xml_receipt(dtol_files):
    receipt = '<RECEIPT success="true"/>'
    with mock.patch.object(
        dtol.ena_requests,
        'post_webin_xml',
        return_value=webin_xml_response(text=receipt),
    ) as post, mock.patch.object(
        dtol, 'handle_submit_receipt', return_value='handled'
    ) as handle:
        assert dtol.submit_biosample_v2('X', 'sampleobj', 'sub1', ['s1']) == 'handled'

    assert post.call_args.args[0] == dtol.ena_v2_service_sync
    assert handle.call_args.args[1] == 'sub1'
    assert handle.call_args.args[2].get('success') == 'true'


def test_dtol_sample_bundle_is_posted_with_the_submission(dtol_files):
    receipt = b'<RECEIPT success="true"/>'
    with mock.patch.object(
        dtol.ena_requests, 'post_xml_files', return_value=mock.Mock(content=receipt)
    ) as post, mock.patch.object(
        dtol, 'get_bundle_biosample_id', return_value='ok'
    ) as get_ids:
        assert dtol.submit_biosample('X', mock.Mock(), 'sub1') == 'ok'

    assert post.call_args.args == (
        dtol.ena_service,
        dtol.user_token,
        dtol.pass_word,
        {'SUBMISSION': 'submission_X.xml', 'SAMPLE': 'bundle_X.xml'},
    )
    assert get_ids.call_args.args[1] == 'sub1'
    # The XML files are removed once ENA has answered
    assert not (dtol_files / 'submission_X.xml').exists()


def test_dtol_sample_bundle_rejected_by_ena_marks_the_samples(dtol_files):
    receipt = (
        b'<RECEIPT success="false"><SAMPLE alias="a1"/>'
        b'<MESSAGES><ERROR>Invalid taxon</ERROR></MESSAGES></RECEIPT>'
    )
    sampleobj = mock.Mock()
    with mock.patch.object(
        dtol.ena_requests, 'post_xml_files', return_value=mock.Mock(content=receipt)
    ):
        status = dtol.submit_biosample('X', sampleobj, 'sub1')

    assert status == {'status': 'error', 'msg': 'Invalid taxon<br>'}
    sampleobj.add_rejected_status.assert_called_once_with(status, 'a1')


def test_dtol_sample_bundle_post_failure_resets_the_submission(dtol_files):
    with mock.patch.object(
        dtol.ena_requests, 'post_xml_files', side_effect=ConnectionError('refused')
    ), mock.patch.object(dtol, 'Submission') as submission_da, mock.patch.object(
        dtol, 'notify_frontend'
    ):
        assert dtol.submit_biosample('X', mock.Mock(), 'sub1') is False

    submission_da.return_value.reset_dtol_submission_status.assert_called_once_with(
        'sub1'
    )


def test_dtol_study_is_posted_with_the_project_xml(dtol_files):
    receipt = b'<RECEIPT success="true"/>'
    with mock.patch.object(dtol, 'Profile') as profile_da, mock.patch.object(
        dtol, 'build_submission_xml'
    ), mock.patch.object(
        dtol.ena_requests, 'post_xml_files', return_value=mock.Mock(content=receipt)
    ) as post, mock.patch.object(
        dtol.os, 'remove'
    ), mock.patch.object(
        dtol,
        'get_study_id',
        return_value={
            'status': 'ok',
            'bioproject_accession': 'PRJEB1',
            'sra_study_accession': 'ERP1',
        },
    ), mock.patch.object(
        dtol, 'notify_frontend'
    ) as notify, mock.patch.object(
        dtol.ET, 'dump'
    ):
        profile_da.return_value.get_record.return_value = {
            'copo_id': 'copo1',
            'title': 'A study',
            'description': 'About it',
        }
        dtol.create_study('p1', 'sub1')

    assert post.call_args.args[3] == {
        'SUBMISSION': 'submission_p1.xml',
        'PROJECT': 'study_p1.xml',
    }
    assert 'alias="copo1"' in (dtol_files / 'study_p1.xml').read_text()
    assert 'PRJEB1' in notify.call_args.kwargs['msg']


def test_dtol_already_registered_sample_is_looked_up_at_ena():
    error = (
        'The object being added already exists in the submission account '
        'with accession: "ERS1234567"'
    )
    report = json.dumps(
        [{'report': {'id': 'ERS1234567', 'secondaryId': 'SAMEA1'}}]
    ).encode()
    with mock.patch.object(
        dtol.ena_requests, 'get', return_value=mock.Mock(content=report)
    ) as get, mock.patch.object(dtol, 'Source') as source_da, mock.patch.object(
        dtol, 'logger'
    ):
        assert dtol.handle_common_ena_error(error, 'source1') is True

    assert get.call_args.args == (
        dtol.ena_report + '/ERS1234567',
        dtol.user_token,
        dtol.pass_word,
    )
    source_da.return_value.add_accession.assert_called_once_with(
        'SAMEA1', 'ERS1234567', 'ERA0000000', 'source1'
    )


def test_dtol_other_errors_are_not_looked_up():
    with mock.patch.object(dtol.ena_requests, 'get') as get:
        assert dtol.handle_common_ena_error('Invalid taxon', 'source1') is False

    get.assert_not_called()


# --- Webin-CLI: barcoding sequences and assemblies ---


@pytest.fixture
def run_webin_cli():
    with mock.patch.object(
        tagged_seq, 'run_webin_cli_command', return_value=(0, 'ERZ1 assigned')
    ) as tagged, mock.patch.object(
        ena_assembly, 'run_webin_cli_command', return_value=(0, 'ERZ2 assigned')
    ) as assembly:
        yield tagged, assembly


def tagged_seq_submission(ena_service):
    obj = tagged_seq.EnaTaggedSequence.__new__(tagged_seq.EnaTaggedSequence)
    obj.user_token, obj.pass_word, obj.ena_service = 'Webin-1', 'secret', ena_service
    obj.the_submission = '/work/sub1'
    return obj


@pytest.mark.parametrize(
    'ena_service, test',
    [
        ('https://wwwdev.ebi.ac.uk/ena/submit', True),
        ('https://www.ebi.ac.uk/ena/submit', False),
    ],
)
def test_barcoding_sequences_use_webin_cli_with_2gb(run_webin_cli, ena_service, test):
    tagged, _ = run_webin_cli
    obj = tagged_seq_submission(ena_service)

    assert obj._run_webin_cli('/work/sub1/manifest.txt', 'validate') == (
        0,
        'ERZ1 assigned',
    )

    tagged.assert_called_once_with(
        'Webin-1',
        'secret',
        '/work/sub1/manifest.txt',
        'sequence',
        'validate',
        test=test,
        max_memory='2048m',
    )


def test_barcoding_submit_runs_webin_cli_on_the_manifest(run_webin_cli):
    tagged, _ = run_webin_cli
    obj = tagged_seq_submission('https://wwwdev.ebi.ac.uk/ena/submit')

    with mock.patch.object(tagged_seq, 'notify_tagged_seq_status'), mock.patch.object(
        tagged_seq, 'logger'
    ):
        assert obj._submit_tagged_seq('p1') == 'ERZ1 assigned'

    assert tagged.call_args.args[2:5] == (
        '/work/sub1/manifest.txt',
        'sequence',
        'submit',
    )


def test_assembly_submit_runs_webin_cli_with_the_assembly_context(run_webin_cli):
    _, assembly = run_webin_cli

    with mock.patch.object(ena_assembly, 'notify_assembly_status'), mock.patch.object(
        ena_assembly, 'logger'
    ):
        assert ena_assembly._submit_assembly('/work/manifest.txt', 'p1', 'genome') == (
            0,
            'ERZ2 assigned',
        )

    args, kwargs = assembly.call_args
    assert args == (
        ena_assembly.user_token,
        ena_assembly.pass_word,
        '/work/manifest.txt',
        'genome',
        'submit',
    )
    assert kwargs == {'test': 'dev' in ena_assembly.ena_service}
