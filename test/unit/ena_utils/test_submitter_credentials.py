'''Unit tests for which Webin account a submission to ENA is sent from.

MongoDB and ENA are mocked.

To execute these tests, run: $ pytest test/unit/ena_utils/test_submitter_credentials.py
'''

from contextlib import ExitStack
from types import SimpleNamespace
from unittest import mock

import pytest
from bson import ObjectId

from common.dal import submission_da
from common.repositories import base
from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import receipts, reports
from common.repositories.ena import submission as ena_submission
from common.repositories.ena.upload import file_transfer
from src.apps.copo_assembly_submission.utils import ena_assembly
from src.apps.copo_barcoding_submission.utils import ena_tagged_sequence as barcoding
from src.apps.copo_dtol_submission import views as dtol_views
from src.apps.copo_dtol_submission.utils import dtol_submission as dtol
from src.apps.copo_profile import views as profile_views
from src.apps.copo_read_submission.utils import ena_read, ena_read_submission
from src.apps.copo_schema_submission.utils import copo_schema
from src.apps.copo_schema_submission.utils import ena_submission as schema_submission
from src.apps.copo_seq_annotation_submission.utils import ena_annotation as annotation

SUB_ID = str(ObjectId())
SUBMITTER = {'submitter': 9, 'credential_source': 'user'}
OWN_LOGIN = {
    'webin_user': 'Webin-9@example.org',
    'user_token': 'Webin-9',
    'webin_domain': 'example.org',
    'password': 'pw9',
}
OWN = ('Webin-9', 'pw9')
OWN_CREDENTIALS = {**OWN_LOGIN, 'submitter': 9}
OWN_ACCOUNT = {'webin_user': 'Webin-9@example.org', 'submitter': 9}
COPO_ACCOUNT = ena_accounts.account_of(None)
STUDY = 'PRJEB1'
OTHER_SUBMITTER = {'submitter': 5, 'credential_source': 'user'}


def registered(account):
    '''A study registered from `account`, then submitted to by user 5.'''
    return {
        **OTHER_SUBMITTER,
        'accessions': {'project': [{'accession': STUDY}]},
        'ena_accounts': {STUDY: account},
    }


@pytest.fixture(autouse=True)
def logins():
    '''The Webin logins that users have saved, by user ID: only user 9's.'''
    logins = {9: OWN_LOGIN}

    def resolve(sub, repo_key='ena'):
        login = logins.get(sub.get('submitter'))
        return dict(login) if login else None

    with mock.patch.object(
        base, 'resolve_for_submission', side_effect=resolve
    ), mock.patch.object(
        base,
        'load_user_credentials',
        side_effect=lambda user, repo_key: logins.get(user),
    ), mock.patch.object(
        ena_accounts, 'logger'
    ):
        yield logins


@pytest.fixture
def patch():
    '''Patch several names of a module until the end of the test.'''
    with ExitStack() as stack:

        def patch_names(module, *names, **values):
            for name in names:
                values[name] = mock.MagicMock()
            for name, value in values.items():
                stack.enter_context(mock.patch.object(module, name, value))
            return SimpleNamespace(**values)

        yield patch_names


# --- The submission record ---


@pytest.fixture
def record():
    '''Submission(), with user 9 logged in and a mocked collection.'''
    da = submission_da.Submission.__new__(submission_da.Submission)
    da.handle = mock.MagicMock()
    da.handle.find_one.return_value = {'_id': SUB_ID}
    da.handle.find.return_value.limit.return_value = []
    with mock.patch.object(
        da, 'get_collection_handle', return_value=da.handle
    ), mock.patch.object(
        submission_da.ThreadLocal,
        'get_current_user',
        return_value=SimpleNamespace(id=9),
    ) as user, mock.patch.object(
        submission_da, 'cursor_to_list', return_value=[]
    ), mock.patch.object(
        submission_da.helpers, 'get_tol_profile_types', return_value=['dtol']
    ):
        da.current_user = user
        yield da


SCHEDULERS = [
    'make_assembly_submission_uploading',
    'make_seq_annotation_submission_uploading',
    'make_tagged_seq_submission_pending',
]


def saved(record):
    return record.handle.update_one.call_args.args[1]['$set']


@pytest.mark.parametrize('schedule', SCHEDULERS)
def test_scheduling_records_the_submitter(record, schedule):
    getattr(record, schedule)(SUB_ID, ['id1'])

    assert SUBMITTER.items() <= saved(record).items()


@pytest.mark.parametrize('schedule', SCHEDULERS)
def test_scheduling_without_a_user_keeps_the_recorded_submitter(record, schedule):
    record.current_user.return_value = None

    getattr(record, schedule)(SUB_ID, ['id1'])

    assert 'submitter' not in saved(record)


@pytest.mark.parametrize(
    'schedule, status',
    [
        ('make_assembly_submission_uploading', 'assembly_status'),
        ('make_seq_annotation_submission_uploading', 'seq_annotation_status'),
    ],
)
def test_the_submitter_is_not_changed_while_a_submission_is_running(
    record, schedule, status
):
    record.handle.find_one.return_value = {'_id': SUB_ID, status: 'sending'}

    assert getattr(record, schedule)(SUB_ID, ['id1'])['status'] == 'error'
    record.handle.update_one.assert_not_called()


@pytest.mark.parametrize(
    'query',
    [
        'get_assembly_pending_submission',
        'get_seq_annotation_pending_submission',
        'get_tagged_seq_pending_submission',
        'get_pending_dtol_samples',
        'get_async_analysis_submission',
    ],
)
def test_pending_submissions_are_read_with_their_submitter(record, query):
    getattr(record, query)()

    projection = record.handle.find.call_args.args[1]
    assert projection['submitter'] == projection['credential_source'] == 1


@pytest.mark.parametrize(
    'update, entries',
    [
        ('update_submission_async', 'submission'),
        ('update_seq_annotation_submission_async', 'seq_annotation_submission'),
    ],
)
def test_the_account_is_saved_with_the_poll_url(record, update, entries):
    getattr(record, update)(SUB_ID, 'href', ['id1'], 'ERA1', OWN_ACCOUNT)

    entry = record.handle.update_one.call_args.args[1]['$push'][entries]
    assert entry['ena_account'] == OWN_ACCOUNT


# --- Pollers ---


def poll_dtol(patch, sub):
    da = patch(dtol, 'Submission', 'logger', 'notify_frontend').Submission
    da.return_value.get_async_submission.return_value = [sub]
    dtol.poll_asyn_ena_submission()


def poll_annotations(patch, sub):
    da = patch(annotation, 'Submission', 'logger').Submission
    da.return_value.get_async_seq_annotation_submission.return_value = [sub]
    annotation.poll_asyn_seq_annotation_submission_receipt()


@pytest.mark.parametrize(
    'run, module, entries',
    [
        (poll_dtol, dtol, 'submission'),
        (poll_annotations, annotation, 'seq_annotation_submission'),
    ],
)
def test_receipts_are_polled_from_the_account_each_was_sent_from(
    patch, run, module, entries
):
    # The record's submitter is the latest one, who did not send the first entry
    sub = {
        '_id': SUB_ID,
        'profile_id': 'p1',
        **SUBMITTER,
        entries: [
            {'id': 'a', 'href': 'copo'},
            {'id': 'b', 'href': 'own', 'ena_account': OWN_ACCOUNT},
        ],
    }
    with mock.patch.object(
        receipts, 'poll', return_value=mock.Mock(status_code=202)
    ) as poll:
        run(patch, sub)

    assert [c.args for c in poll.call_args_list] == [
        ('copo', module.user_token, module.pass_word),
        ('own', *OWN),
    ]


def test_analyses_are_polled_from_the_account_each_was_sent_from(patch):
    da = patch(
        schema_submission, 'Submission', 'EnaSubmissionHelper', 'logger'
    ).Submission
    da.return_value.get_async_analysis_submission.return_value = [
        {
            '_id': SUB_ID,
            'profile_id': 'p1',
            **SUBMITTER,
            'analysis_submission': [
                {'id': 'a', 'href': 'copo', 'ena_account': COPO_ACCOUNT},
                {'id': 'b', 'href': 'own', 'ena_account': OWN_ACCOUNT},
                {'id': 'c', 'href': 'older'},  # Sent before this was saved
            ],
        }
    ]
    with mock.patch.object(
        receipts, 'poll', return_value=mock.Mock(status_code=202)
    ) as poll:
        schema_submission.poll_asyn_analysis_submission_receipt()

    copo = (schema_submission.user_token, schema_submission.pass_word)
    assert [c.args for c in poll.call_args_list] == [
        ('copo', *copo),
        ('own', *OWN),
        ('older', *OWN),
    ]


def test_the_account_is_saved_with_an_analysis(patch):
    da = patch(ena_submission, 'Submission').Submission
    helper = ena_submission.EnaSubmissionHelper.__new__(
        ena_submission.EnaSubmissionHelper
    )
    helper.submission_id, helper.credentials = SUB_ID, OWN_CREDENTIALS

    helper._handle_async_receipt(
        '{"submissionId": "E", "_links": {"poll": {"href": "h"}}}', 'S1', ['a1'], 'x'
    )

    entry = da.return_value.update_analysis_submission_async.call_args.args[1]
    assert entry['ena_account'] == OWN_ACCOUNT


@pytest.mark.parametrize(
    'study, expected',
    [
        ({'study_id': 'S1'}, OWN_CREDENTIALS),  # New, so its own submitter's
        ({'study_id': 'S1', 'accession_ena': STUDY}, None),  # COPO registered it
    ],
)
def test_each_single_cell_study_uses_its_own_account(patch, study, expected):
    class Stop(Exception):
        pass

    mocks = patch(
        schema_submission,
        'Submission',
        'SchemaRecords',
        'EnaSubmissionHelper',
        'logger',
    )
    mocks.Submission.return_value.get_pending_submission.return_value = [
        # Someone else was the last to submit to the profile
        {'_id': SUB_ID, 'profile_id': 'p1', 'study': ['S1'], **registered(COPO_ACCOUNT)}
    ]
    mocks.SchemaRecords.find_record.return_value = {
        '_id': 'sc1',
        'components': {'study': [study]},
        'ena_submitter': SUBMITTER,
    }
    mocks.EnaSubmissionHelper.return_value.get_submission_xml.side_effect = Stop

    schema_submission.process_pending_submission_ena()

    assert mocks.EnaSubmissionHelper.call_args.kwargs['credentials'] == expected


def test_submitting_a_single_cell_study_saves_its_submitter(patch):
    mocks = patch(
        copo_schema,
        'Submission',
        'SchemaRecords',
        'Schemas',
        'DataFile',
        'tx',
        'notify_submission_status',
        'render_repository_files_note',
        s3=mock.Mock(
            return_value=mock.Mock(
                check_s3_bucket_for_files=mock.Mock(return_value=({'f.gz': 'e'}, None))
            )
        ),
        verify_s3_checksums=mock.Mock(return_value=([], [])),
        get_current_user=lambda: SimpleNamespace(id=9),
    )
    mocks.SchemaRecords.find_record.return_value = {
        '_id': 'sc1',
        'schema_name': 'x',
        'checklist_id': 'x',
        'components': {'study': [{'study_id': 'S1', 'accession_ena': STUDY}]},
    }
    mocks.Schemas.return_value.get_submission_repository.return_value.to_dict.return_value = (
        {}
    )
    mocks.Schemas.return_value.get_all_files.return_value = ['f.gz']
    mocks.Submission.return_value.execute_query.return_value = [{'_id': SUB_ID}]
    mocks.Submission.return_value.make_submission_downloading.return_value = {}
    mocks.DataFile.return_value.get_all_records_columns.return_value = [
        {'_id': 'f1', 'file_name': 'f.gz'}
    ]
    mocks.tx.make_transfer_record.return_value = (True, '')

    with mock.patch('src.apps.copo_schema_submission.tasks.process_ena_submission'):
        result = copo_schema.submit_schema_record('p1', 'S1')

    assert result['status'] == 'success'
    records = mocks.SchemaRecords.for_record_id.return_value
    records.get_collection_handle.return_value.update_one.assert_called_once_with(
        {'_id': 'sc1'}, {'$set': {'ena_submitter': SUBMITTER}}
    )
    mocks.tx.assign_files_to_account.assert_called_once_with(
        SUB_ID, ['f1'], study=STUDY, submitter=SUBMITTER
    )


# --- Assemblies ---


def run_assemblies(patch, *subs):
    mocks = patch(
        ena_assembly,
        'Submission',
        'Assembly',
        'EnaSubmissionHelper',
        'logger',
        'notify_assembly_status',
    )
    da = mocks.Submission.return_value
    da.get_assembly_pending_submission.return_value = [
        {'_id': SUB_ID, 'profile_id': 'p1', 'assemblies': [], **sub} for sub in subs
    ]
    ena_assembly.process_assembly_pending_submission()
    return mocks


def test_assemblies_are_submitted_with_the_submitters_login(patch):
    mocks = run_assemblies(patch, SUBMITTER, {})

    used = [c.kwargs['credentials'] for c in mocks.EnaSubmissionHelper.call_args_list]
    assert used == [OWN_CREDENTIALS, None]


def test_a_missing_login_is_not_replaced_by_copos(patch, logins):
    # The next submission is still processed
    logins.clear()

    mocks = run_assemblies(patch, registered(OWN_ACCOUNT), {'profile_id': 'p2'})

    assert [
        c.kwargs['profile_id'] for c in mocks.EnaSubmissionHelper.call_args_list
    ] == ['p2']
    assert any(
        c.kwargs['action'] == 'error'
        for c in mocks.notify_assembly_status.call_args_list
    )


# --- Barcoding ---


def test_barcodes_use_each_submitters_login_in_turn(patch, tmp_path):
    mocks = patch(
        barcoding,
        'Submission',
        'EnaSubmissionHelper',
        'logger',
        'ThreadLocal',
        'notify_tagged_seq_status',
        'TaggedSequence',
    )
    mocks.Submission.return_value.get_tagged_seq_pending_submission.return_value = [
        {'_id': SUB_ID, 'profile_id': 'p1', 'tagged_seqs': [], **SUBMITTER},
        {'_id': SUB_ID, 'profile_id': 'p2', 'tagged_seqs': []},
    ]
    obj = barcoding.EnaTaggedSequence()
    copo = (obj.user_token, obj.pass_word)
    used = []

    def register_project(*args, **kwargs):
        used.append((obj.user_token, obj.pass_word))
        return dict(status=False, message='stop here')

    with mock.patch.object(
        barcoding.EnaTaggedSequence, 'submission_path', str(tmp_path)
    ), mock.patch.object(
        obj, '_register_project', side_effect=register_project
    ), mock.patch.object(
        obj, '_reject_submission'
    ):
        obj.processing_pending_tagged_seq_submission()

    assert used == [OWN, copo]
    assert [
        c.kwargs['credentials'] for c in mocks.EnaSubmissionHelper.call_args_list
    ] == [OWN_CREDENTIALS, None]


# --- Sequence annotations ---


@pytest.mark.parametrize(
    'annotation_type', ['sequence_annotation', 'decoupled_annotation']
)
def test_annotations_are_submitted_with_the_submitters_login(patch, annotation_type):
    mocks = patch(
        annotation,
        'Submission',
        'SequenceAnnotation',
        'EnaSubmissionHelper',
        'DataFile',
        'logger',
        'notify_annotation_status',
        build_analysis_dom=mock.Mock(return_value=annotation.ET.Element('ANALYSIS')),
        build_submission_dom=mock.Mock(
            return_value=annotation.ET.Element('SUBMISSION')
        ),
        submit_decoupled_annotation_with_webin_cli=mock.Mock(return_value=('E1', '')),
    )
    mocks.Submission.return_value.get_seq_annotation_pending_submission.return_value = [
        {'_id': SUB_ID, 'profile_id': 'p1', 'seq_annotations': ['a1'], **SUBMITTER}
    ]
    mocks.SequenceAnnotation.return_value.get_record.return_value = {
        '_id': 'a1',
        'annotation_type': annotation_type,
        'files': ['f1'],
        'title': 't',
        'study': 's',
        'primary_id': 'p',
        'description': 'd',
    }
    receipt = '{"submissionId": "E", "_links": {"poll": {"href": "h"}}}'
    with mock.patch.object(
        annotation.ena_requests,
        'post_webin_xml',
        return_value=mock.Mock(status_code=200, text=receipt),
    ) as post:
        annotation.process_seq_annotation_pending_submission()

    if annotation_type == 'decoupled_annotation':
        assert (
            mocks.EnaSubmissionHelper.call_args.kwargs['credentials'] == OWN_CREDENTIALS
        )
        return
    assert post.call_args.args[1:3] == OWN
    save = mocks.Submission.return_value.update_seq_annotation_submission_async
    assert save.call_args.kwargs['ena_account'] == OWN_ACCOUNT


# --- DToL samples ---


def test_dtol_samples_are_submitted_with_the_submitters_login(patch):
    submit = mock.Mock(return_value={'status': 'ok'})
    mocks = patch(
        dtol,
        'Submission',
        'Sample',
        'Source',
        'logger',
        'log_message',
        'build_bundle_sample_xml',
        'build_specimen_sample_xml',
        'build_submission_xml',
        update_bundle_sample_xml=mock.Mock(return_value=True),
        submit_biosample_v2=submit,
    )
    mocks.Submission.return_value.get_pending_dtol_samples.return_value = [
        {
            '_id': SUB_ID,
            'profile_id': 'p1',
            'type': 'dtol',
            'dtol_samples': ['s1'],
            **SUBMITTER,
        }
    ]
    mocks.Sample.return_value.get_record.return_value = {
        '_id': 's1',
        'profile_id': 'p1',
        'status': 'processing',
        'public_name': 'ilAbc1',
        'tol_project': 'DTOL',
        'SPECIMEN_ID': 'SPEC1',
        'TAXON_ID': '1',
        'species_list': [{'SYMBIONT': 'TARGET', 'TAXON_ID': '1'}],
        'sampleDerivedFrom': 'SAMEA1',
    }
    source = mocks.Source.return_value
    source.get_specimen_biosample.side_effect = [
        [],
        [{'biosampleAccession': 'SAMEA1'}],
    ]
    source.get_by_specimen.return_value = [{'_id': 'src1', 'public_name': 'ilAbc1'}]

    dtol.process_pending_dtol_samples()

    # The specimen, then the samples to modify and the samples to add
    assert [c.kwargs['async_send'] for c in submit.call_args_list] == [
        False,
        True,
        True,
    ]
    assert all(
        c.kwargs['credentials'] == OWN_CREDENTIALS for c in submit.call_args_list
    )
    # The specimen's account is saved for other profiles that use it
    source.update_field.assert_called_with('ena_account', OWN_ACCOUNT, 'src1')


@pytest.mark.parametrize(
    'source, expected',
    [
        ({}, OWN_CREDENTIALS),
        ({'biosampleAccession': 'SAMEA1', 'ena_account': COPO_ACCOUNT}, None),
        ({'biosampleAccession': 'SAMEA1', 'ena_account': OWN_ACCOUNT}, OWN_CREDENTIALS),
    ],
    ids=['new', 'copo', 'user'],
)
def test_dtol_specimens_keep_the_account_that_registered_them(source, expected):
    submission = {'_id': SUB_ID, 'profile_id': 'p1', **SUBMITTER}

    assert dtol.specimen_credentials(source, submission) == expected


def test_dtol_specimens_from_before_accounts_were_saved_are_looked_up(patch):
    source_da = patch(dtol, 'Source').Source
    source = {'_id': 'src1', 'biosampleAccession': 'SAMEA1', 'sraAccession': 'ERS1'}
    with mock.patch.object(
        ena_accounts, 'find_owner', return_value=COPO_ACCOUNT
    ) as find_owner:
        credentials = dtol.specimen_credentials(
            source, {'profile_id': 'p1', **SUBMITTER}
        )

    assert credentials is None
    find_owner.assert_called_once_with('samples', 'ERS1', 9, 'p1')
    source_da.return_value.update_field.assert_called_once_with(
        'ena_account', COPO_ACCOUNT, 'src1'
    )


def test_dtol_samples_are_grouped_by_account():
    credentials = {'s1': None, 's2': OWN_CREDENTIALS, 's3': None}

    assert dtol.group_by_account(['s1', 's2', 's3'], credentials) == [
        (None, ['s1', 's3']),
        (OWN_CREDENTIALS, ['s2']),
    ]


def test_dtol_xml_is_posted_with_the_given_login(patch, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / 'submission_X.xml').write_text('<SUBMISSION/>')
    (tmp_path / 'bundle_X.xml').write_text('<SAMPLE_SET/>')
    da = patch(dtol, 'Submission', 'logger').Submission
    receipt = '{"submissionId": "E", "_links": {"poll": {"href": "h"}}}'
    with mock.patch.object(
        dtol.ena_requests,
        'post_webin_xml',
        return_value=mock.Mock(status_code=200, text=receipt),
    ) as post:
        dtol.submit_biosample_v2(
            'X',
            mock.Mock(),
            SUB_ID,
            ['s1'],
            async_send=True,
            credentials=OWN_CREDENTIALS,
        )

    assert post.call_args.args[1:3] == OWN
    save = da.return_value.update_submission_async
    assert save.call_args.kwargs['ena_account'] == OWN_ACCOUNT


def accept_samples_view():
    # Neither decorator exposes the function, so take it from the closures
    view = dtol_views.add_sample_to_dtol_submission.__wrapped__
    return next(
        c.cell_contents
        for c in view.__closure__
        if getattr(c.cell_contents, '__name__', '') == 'add_sample_to_dtol_submission'
    )


def test_accepting_dtol_samples_records_the_submitter_before_they_are_pending(patch):
    mocks = patch(
        dtol_views,
        'Submission',
        'Sample',
        'Profile',
        'AssociatedProfileType',
        'notify_frontend',
        'get_current_user',
    )
    sample_id = str(ObjectId())
    mocks.Profile.return_value.get_record.return_value = {'type': 'dtol'}
    da = mocks.Submission.return_value
    da.get_dtol_submission_for_profile.return_value = {
        '_id': SUB_ID,
        'dtol_status': 'complete',
        'dtol_samples': [],
    }
    mocks.Sample.return_value.get_all_records_columns.return_value = [
        {'_id': sample_id, 'status': 'pending'}
    ]
    request = mock.Mock(POST={'sample_ids': f'["{sample_id}"]', 'profile_id': 'p1'})

    assert accept_samples_view()(request).status_code == 200

    calls = [c[0] for c in da.method_calls]
    assert calls.index('record_submitter') < calls.index('save_record')
    da.record_submitter.assert_called_once_with(SUB_ID)


# --- Reads ---


@pytest.fixture
def reads(patch):
    mocks = patch(ena_read_submission, 'EnaSubmissionHelper', 'logger')
    obj = ena_read_submission.EnaReads(submission_id=SUB_ID)
    obj.helper = mocks.EnaSubmissionHelper
    return obj


def login(reads):
    return reads.user_token, reads.pass_word, reads.webin_user, reads.webin_domain


def test_reads_are_submitted_with_the_submitters_login(patch, reads):
    class Stop(Exception):
        pass

    handle = mock.MagicMock()
    handle.find_one.return_value = {'profile_id': 'p1', **SUBMITTER}
    patch(
        ena_read_submission,
        get_submission_handle=lambda: handle,
        notify_read_status=mock.Mock(side_effect=Stop),
    )

    with pytest.raises(Stop):
        reads._submit()

    assert login(reads) == (*OWN, 'Webin-9@example.org', 'example.org')
    assert reads.helper.call_args.kwargs['credentials'] == OWN_CREDENTIALS
    assert handle.find_one.call_args.args[1]['submitter'] == 1


def test_reads_without_a_submitter_use_copos_login(reads):
    before = login(reads)

    reads._use_account({'profile_id': 'p1'})

    assert login(reads) == before


# --- Data files that are in another account's upload area ---


@pytest.fixture
def transfers():
    with mock.patch.object(
        file_transfer, 'get_submission_handle'
    ) as submissions, mock.patch.object(file_transfer, 'EnaFileTransfer') as transfer:
        submissions.return_value.find_one.return_value = {'_id': SUB_ID, **SUBMITTER}
        handle = transfer.return_value.get_collection_handle.return_value

        def reupload(*records):
            handle.find.return_value = [
                {'_id': i, 'status': 'complete', **record}
                for i, record in enumerate(records)
            ]
            file_transfer.assign_files_to_account(SUB_ID, ['f1'])
            return {
                c.args[0]['_id']: c.args[1]['$set']
                for c in handle.update_one.call_args_list
            }

        reupload.submissions = submissions
        yield reupload


def test_files_in_another_accounts_area_are_uploaded_again(transfers):
    updates = transfers(
        {},  # From before the account was saved: COPO's
        {'webin_user': OWN_LOGIN['webin_user']},
        {'webin_user': 'Webin-5', 'is_archived': True},
        {'webin_user': OWN_LOGIN['webin_user'], 'status': 'failed'},
    )

    assert {i: u['transfer_status'] for i, u in updates.items()} == {0: 5, 2: 1, 3: 1}
    assert all(u['status'] == 'pending' for u in updates.values())


def test_files_stay_in_copos_area_if_copos_login_is_used(transfers):
    transfers.submissions.return_value.find_one.return_value = {'_id': SUB_ID}

    assert transfers({}, {'webin_user': file_transfer.WEBIN_USER}) == {}


def test_a_file_is_not_uploaded_if_the_accounts_login_is_missing(patch, logins):
    logins.clear()
    submission = {'_id': SUB_ID, **registered(OWN_ACCOUNT)}
    mocks = patch(
        file_transfer,
        'transfer_to_ena',
        'mark_failed',
        'logger',
        get_submission_handle=lambda: mock.Mock(
            find_one=mock.Mock(return_value=submission)
        ),
    )

    file_transfer.to_ena(mock.Mock(), {'submission_id': SUB_ID, 'local_path': 'f'})

    mocks.transfer_to_ena.assert_not_called()
    assert 'Webin-9' in mocks.mark_failed.call_args.kwargs['reason']


def test_files_of_a_new_study_go_to_its_submitter(patch):
    submission = {'_id': SUB_ID, **registered(COPO_ACCOUNT)}
    patch(
        file_transfer,
        get_submission_handle=lambda: mock.Mock(
            find_one=mock.Mock(return_value=submission)
        ),
    )
    file = {'submission_id': SUB_ID}

    assert file_transfer._resolve_transfer_credentials(file) is None
    assert (
        file_transfer._resolve_transfer_credentials(
            {**file, 'ena_study': '', 'ena_submitter': SUBMITTER}
        )
        == OWN_CREDENTIALS
    )


def test_submitting_reads_records_the_submitter_then_checks_the_files(patch):
    file_id, sample_id = str(ObjectId()), str(ObjectId())
    mocks = patch(
        ena_read,
        'Submission',
        'SubmissionQueue',
        'Sample',
        'DataFile',
        'ThreadLocal',
        'assign_files_to_account',
        current_submitter=lambda: SUBMITTER,
    )
    mocks.DataFile.return_value.get_all_records_columns.return_value = []
    handle = mocks.Submission.return_value.get_collection_handle.return_value
    handle.find_one.return_value = {'_id': SUB_ID, 'repository': 'ena'}
    mocks.SubmissionQueue.return_value.execute_query.return_value = []

    # The files are looked up by account, so the submitter has to be saved first
    def reupload(*args):
        assert SUBMITTER.items() <= handle.update_one.call_args.args[1]['$set'].items()

    mocks.assign_files_to_account.side_effect = reupload

    result = ena_read.submit_read('p1', target_ids=[f'{sample_id}_{file_id}'])

    assert result['status'] == 'success'
    mocks.assign_files_to_account.assert_called_once_with(SUB_ID, [file_id])


@pytest.mark.parametrize('status, checked', [('success', True), ('error', False)])
def test_resubmitting_annotations_checks_their_files(patch, status, checked):
    mocks = patch(annotation, 'Submission', 'SequenceAnnotation')
    da = mocks.Submission.return_value
    da.get_all_records_columns.return_value = [{'_id': SUB_ID}]
    da.make_seq_annotation_submission_uploading.return_value = {'status': status}
    mocks.SequenceAnnotation.return_value.get_records.return_value = [{'files': ['f1']}]

    with mock.patch.object(annotation.tx, 'assign_files_to_account') as reupload:
        annotation.submit_seq_annotation('p1', None, 'a1')

    da.make_seq_annotation_submission_uploading.assert_called_once_with(SUB_ID, ['a1'])
    assert reupload.call_args_list == ([mock.call(SUB_ID, ['f1'])] if checked else [])


# --- Releasing a study ---


def test_schema_study_is_released_from_the_account_that_registered_it(patch):
    mocks = patch(schema_submission, 'Submission', 'EnaSubmissionHelper')
    columns = mocks.Submission.return_value.get_all_records_columns
    columns.return_value = [{'_id': SUB_ID, **registered(OWN_ACCOUNT)}]

    schema_submission.release_study(
        'p1', {'components': {'study': [{'accession_ena': STUDY}]}}
    )

    assert mocks.EnaSubmissionHelper.call_args.kwargs['credentials'] == OWN_CREDENTIALS
    projection = columns.call_args.kwargs['projection']
    assert submission_da.ACCOUNT_FIELDS.items() <= projection.items()


def test_profile_study_is_released_from_the_account_that_registered_it(patch):
    mocks = patch(
        profile_views,
        'Submission',
        'logger',
        get_study_status=mock.Mock(
            return_value=[{'report': {'releaseStatus': 'PRIVATE'}}]
        ),
    )
    mocks.Submission.return_value.execute_query.return_value = [
        {
            '_id': SUB_ID,
            **registered(OWN_ACCOUNT),
        }
    ]
    with mock.patch.object(
        profile_views.ena_requests,
        'post_submission_xml',
        return_value=mock.Mock(text='<RECEIPT success="true"/>'),
    ) as post:
        response = profile_views.release_study.__wrapped__(mock.Mock(), 'p1')

    assert response.status_code == 200
    assert post.call_args.args[1:3] == OWN
    status = mocks.get_study_status.call_args.kwargs
    assert (status['user_token'], status['pass_word']) == OWN


@pytest.mark.parametrize('release', ['process_study_release', 'release_study'])
def test_reads_study_is_released_from_the_account_that_registered_it(
    patch, reads, release
):
    patch(ena_read_submission, 'update_submission_status', 'get_study_status')
    helper = reads.helper.return_value
    helper.collection_handle.find_one.return_value = registered(OWN_ACCOUNT)
    helper.get_study_accessions.return_value = []

    with mock.patch.object(reads, 'create_submission_location'):
        getattr(reads, release)()

    assert login(reads)[:2] == OWN


# --- File status shown in the tables ---


def test_file_status_uses_the_submitters_login():
    assert reports.account_login(SUBMITTER) == {
        'user_token': 'Webin-9',
        'pass_word': 'pw9',
    }
    assert reports.account_login({}) == {}


def test_file_status_table_is_shown_if_the_login_is_missing(logins):
    logins.clear()

    with mock.patch.object(reports, 'logger'):
        assert reports.account_login(registered(OWN_ACCOUNT)) == {}
