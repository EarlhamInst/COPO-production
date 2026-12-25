'''Unit tests for how barcoding manifests are submitted to ENA.

To execute these tests, run: $ pytest test/unit/barcoding_submission/test_ena_tagged_sequence.py
'''

import copy
from types import SimpleNamespace
from unittest import mock

import pytest
from bson import ObjectId
from lxml import etree

from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import submission as ena_submission
from src.apps.copo_barcoding_submission.utils import ena_tagged_sequence as module

SUBMISSION_ID = ObjectId()
BARCODE_ID = ObjectId()
PROFILE_ID = 'profile1'
STUDY_ACCESSION = 'PRJEB00001'
CHECKLIST = {
    'primary_id': 'ERT000020',
    'name': 'COI gene',
    'fields': {'ORGANISM': {'name': 'Organism', 'type': 'TEXT_FIELD'}},
}
PROJECT_RECEIPT = (
    f'<RECEIPT success="true"><PROJECT accession="{STUDY_ACCESSION}" '
    f'alias="{SUBMISSION_ID}" status="PRIVATE"/></RECEIPT>'
).encode()
REJECTED_RECEIPT = (
    b'<RECEIPT success="false"><MESSAGES><ERROR>Title is missing</ERROR>'
    b'</MESSAGES></RECEIPT>'
)


class Barcoding:
    '''One pending submission of one barcode, and what was done with it'''

    def __init__(self, folder):
        self.folder = folder
        self.submission = {
            '_id': SUBMISSION_ID,
            'profile_id': PROFILE_ID,
            'tagged_seqs': [str(BARCODE_ID)],
            'tagged_seq_status': 'sending',
            'accessions': {},
        }
        self.barcode = {
            '_id': BARCODE_ID,
            'checklist_id': CHECKLIST['primary_id'],
            'SPECIMEN_ID': 'S1',
            'TAXON_ID': '6344',
            'ORGANISM': 'Arenicola marina',
        }
        self.receipt = PROJECT_RECEIPT
        self.checklists = [CHECKLIST]
        self.submissions = mock.Mock()
        # Each lookup gives a new copy, as MongoDB does
        self.submissions.find_one.side_effect = lambda *args: copy.deepcopy(
            self.submission
        )
        self.barcodes = mock.Mock()
        self.webin_cli = mock.Mock(return_value=(0, 'accession: ERZ123456'))
        self.notify = mock.Mock()
        self.actions = []

    def post_xml_files(self, service, user, password, xml_files):
        root = etree.parse(xml_files['SUBMISSION']).getroot()
        self.actions.append([action.tag for action in root.find('ACTIONS/ACTION')])
        return SimpleNamespace(content=self.receipt)

    def run(self):
        module.EnaTaggedSequence().processing_pending_tagged_seq_submission()

    def saved_on_barcode(self):
        return self.barcodes.update_many.call_args.args[1]['$set']

    def saved_on_submission(self):
        return self.submissions.update_one.call_args.args[1]['$set']

    def errors_shown(self):
        return [
            call.kwargs['msg']
            for call in self.notify.call_args_list
            if call.kwargs['action'] == 'error'
        ]


@pytest.fixture
def barcoding(tmp_path):
    state = Barcoding(tmp_path / PROFILE_ID)
    helper = ena_submission.EnaSubmissionHelper
    with mock.patch.object(
        module.EnaTaggedSequence, 'submission_path', str(tmp_path)
    ), mock.patch.object(module, 'Submission') as submission, mock.patch.object(
        module, 'TaggedSequence'
    ) as barcodes, mock.patch.object(
        module, 'EnaChecklist'
    ) as checklist, mock.patch.object(
        module, 'ThreadLocal'
    ), mock.patch.object(
        module, 'notify_tagged_seq_status', state.notify
    ), mock.patch.object(
        module.ena_requests, 'post_xml_files', state.post_xml_files
    ), mock.patch.object(
        module, 'run_webin_cli_command', state.webin_cli
    ), mock.patch.object(
        module.EnaTaggedSequence, 'generate_taggedseq_record', return_value={}
    ), mock.patch.object(
        ena_submission, 'Profile'
    ) as profile, mock.patch.object(
        ena_submission, 'get_submission_handle', return_value=state.submissions
    ), mock.patch.object(
        ena_submission, 'notify_submission_status'
    ), mock.patch.object(
        helper, 'get_sra_contacts', return_value={}
    ):
        profile.return_value.get_record.return_value = {
            'title': 'Title',
            'description': 'Description',
        }
        submission.return_value.get_tagged_seq_pending_submission.side_effect = (
            lambda: [copy.deepcopy(state.submission)]
        )
        submission.return_value.get_collection_handle.return_value = state.submissions
        barcodes.return_value.get_records.side_effect = lambda ids: [
            dict(state.barcode)
        ]
        barcodes.return_value.get_collection_handle.return_value = state.barcodes
        checklist.return_value.execute_query.side_effect = (
            lambda *args: state.checklists
        )
        yield state


def test_first_submission_adds_the_study_and_saves_the_accession(barcoding):
    barcoding.run()

    assert barcoding.errors_shown() == []
    assert barcoding.actions == [['ADD']]
    assert barcoding.saved_on_barcode()['accession'] == 'ERZ123456'
    assert barcoding.saved_on_barcode()['status'] == 'accepted'
    assert barcoding.saved_on_submission() == {
        'tagged_seq_status': 'complete',
        'tagged_seqs': [],
    }
    manifest = (barcoding.folder / 'manifest.txt').read_text()
    assert f'STUDY\t{STUDY_ACCESSION}\n' in manifest


def test_later_submissions_modify_the_study(barcoding):
    # ENA rejects a study that is added twice
    barcoding.submission['accessions'] = {'project': [{'accession': STUDY_ACCESSION}]}
    barcoding.submission['ena_accounts'] = {
        STUDY_ACCESSION: ena_accounts.account_of(None)
    }

    barcoding.run()

    assert barcoding.errors_shown() == []
    assert barcoding.actions == [['MODIFY']]


def test_barcodes_are_validated_before_they_are_submitted(barcoding):
    barcoding.run()

    actions = [call.args[4] for call in barcoding.webin_cli.call_args_list]
    assert actions == ['validate', 'submit']


def test_study_errors_from_ena_are_saved_on_the_barcodes(barcoding):
    barcoding.receipt = REJECTED_RECEIPT

    barcoding.run()

    assert 'Title is missing' in barcoding.saved_on_barcode()['error']
    assert 'Title is missing' in barcoding.errors_shown()[0]
    barcoding.webin_cli.assert_not_called()


def test_the_report_of_an_invalid_manifest_is_saved_on_the_barcodes(barcoding):
    # Webin-CLI returns 2 and writes its reasons in a report beside the manifest
    def reject(*args):
        (barcoding.folder / 'manifest.txt.report').write_text('Unknown study')
        return 2, 'ERROR return code 2'

    barcoding.webin_cli.side_effect = lambda *args, **options: reject()

    barcoding.run()

    assert barcoding.saved_on_barcode()['error'] == 'Unknown study'
    assert barcoding.errors_shown() == ['Unknown study']


def test_a_submission_that_fails_unexpectedly_is_tried_again(barcoding):
    barcoding.webin_cli.side_effect = RuntimeError('No connection')

    barcoding.run()

    assert barcoding.saved_on_submission() == {'tagged_seq_status': 'pending'}
    assert 'No connection' in barcoding.errors_shown()[0]


def test_barcodes_that_have_an_accession_are_not_submitted_again(barcoding):
    barcoding.barcode['accession'] = 'ERZ1'

    barcoding.run()

    barcoding.webin_cli.assert_not_called()
    assert barcoding.saved_on_submission()['tagged_seq_status'] == 'complete'


def test_barcodes_whose_checklist_is_missing_are_rejected(barcoding):
    barcoding.checklists = []

    barcoding.run()

    assert barcoding.errors_shown() == ['Barcoding checklist ERT000020 was not found']
    assert barcoding.saved_on_barcode()['error'] == barcoding.errors_shown()[0]
    barcoding.webin_cli.assert_not_called()
