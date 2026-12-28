'''Unit tests for emailing that a LIMS manifest has been submitted to Sapio.

Once a LIMS manifest has been written to the profile's Sapio project, one
email is sent about it with the submitted manifest attached. No email is sent
when the submission failed, and an email that fails to send never changes how
the submission is reported.

To execute these tests, run: $ pytest test/unit/ei_edp/test_lims_submitted_email.py
'''

from io import BytesIO
from pathlib import Path
from unittest import mock

import pytest
from bson import ObjectId
from openpyxl import load_workbook

from src.apps.ei_edp.utils import edp_utils
from src.apps.ei_edp.utils import email as email_module
from src.apps.ei_edp.utils.email import Email

STUDY_ID = 'STUDY1'
BATCH = {
    'batch_id': 'b2',
    'no_of_samples': 2,
    'sample_type': 'Tissue',
    'container_type': 'Plate',
    'related_pip': 'PIP-12',
}
PROFILE = {
    '_id': ObjectId(),
    'title': 'Wheat trial',
    'type': 'ei_edp',
    'sapio_project_id': 'P1',
    'sample_batches': [{**BATCH, 'batch_id': 'b1'}, BATCH],
}
SCHEMAS = {
    'study': [{'term_name': 'study_id', 'term_label': 'Study ID'}],
    'sample': [
        {'term_name': 'SampleId', 'term_label': 'Sample ID'},
        {'term_name': 'taxon_id', 'term_label': 'NCBI Taxon ID'},
    ],
    'library': [{'term_name': 'library_id', 'term_label': 'Library ID'}],
}
COMPONENTS = {
    'study': [{'study_id': STUDY_ID}],
    'sample': [
        {'SampleId': 'S1', 'taxon_id': 4565},
        {'SampleId': 'S2', 'taxon_id': None},
    ],
}
MANIFEST = b'manifest content'
MANIFEST_FILE_NAME = f'lims_manifest_{STUDY_ID}.xlsx'


@pytest.fixture
def sent_emails():
    # Each email that `CopoEmail` was asked to send, with the content of its
    # attachment, which only exists while the email is being sent
    emails = []

    def send(**kwargs):
        path = kwargs.get('attachment_path')
        emails.append(
            {
                **kwargs,
                'attachment_name': Path(path).name if path else None,
                'attachment': Path(path).read_bytes() if path else None,
            }
        )
        return True

    with mock.patch.object(email_module, 'CopoEmail') as copo_email, mock.patch.object(
        email_module, 'logger'
    ), mock.patch.object(email_module, 'ThreadLocal') as thread_local:
        thread_local.get_current_request.return_value.user = mock.Mock(
            is_authenticated=True,
            first_name='Ada',
            last_name='Lovelace',
            email='ada@example.org',
        )
        copo_email.return_value.send.side_effect = send
        yield emails


def notify(profile=PROFILE, result=None):
    email = Email()
    email.notify_lims_manifest_submitted(
        profile,
        batch_name='Batch 2: 2 x Tissue (Plate) - PIP-12',
        study_id=STUDY_ID,
        sample_count=2,
        result=result or {'status': 'success'},
        manifest=MANIFEST,
        manifest_file_name=MANIFEST_FILE_NAME,
    )
    return email


def test_one_email_is_sent_about_the_submission(sent_emails):
    notify()

    (sent,) = sent_emails
    assert len(sent['to']) == 1
    assert sent['sub'] == 'LIMS manifest submitted to Sapio project P1'
    for text in (
        'Wheat trial',
        'P1',
        'Batch 2',
        STUDY_ID,
        'Ada Lovelace (ada@example.org)',
    ):
        assert text in sent['content']


def test_the_manifest_is_attached(sent_emails):
    notify()

    (sent,) = sent_emails
    assert sent['attachment_name'] == MANIFEST_FILE_NAME
    assert sent['attachment'] == MANIFEST


def test_the_attached_manifest_is_removed_once_sent(sent_emails):
    notify()

    (sent,) = sent_emails
    assert not Path(sent['attachment_path']).exists()


def test_samples_not_found_in_sapio_are_listed(sent_emails):
    notify(result={'status': 'warning', 'skipped_samples': ['S9']})

    (sent,) = sent_emails
    assert 'S9' in sent['content']


def test_values_are_escaped_in_the_email(sent_emails):
    notify(profile={**PROFILE, 'title': '<b>Wheat</b>'})

    (sent,) = sent_emails
    assert '&lt;b&gt;Wheat&lt;/b&gt;' in sent['content']
    assert '<b>Wheat</b>' not in sent['content']


def test_an_email_that_fails_to_send_is_recorded(sent_emails):
    with mock.patch.object(email_module, 'CopoEmail') as copo_email:
        copo_email.return_value.send.side_effect = RuntimeError('550')
        email = notify()

    assert len(email.failed_emails) == 1


# --- The attached manifest ---


def test_the_manifest_has_a_sheet_for_each_component_with_records():
    workbook = load_workbook(
        BytesIO(edp_utils.build_submitted_lims_manifest(SCHEMAS, COMPONENTS))
    )

    # The library component has no records so, it has no sheet
    assert workbook.sheetnames == ['study', 'sample']
    rows = list(workbook['sample'].values)
    assert rows == [
        ('Sample ID', 'NCBI Taxon ID'),
        ('S1', '4565'),
        ('S2', None),
    ]


# --- Submitting a LIMS manifest ---


def submit(result):
    with mock.patch.object(edp_utils, 'Profile') as profile_da, mock.patch.object(
        edp_utils, 'SchemaRecords'
    ) as singlecell, mock.patch.object(
        edp_utils, 'Schemas'
    ) as schemas_da, mock.patch.object(
        edp_utils, 'find_batch_by_study_id', return_value=BATCH
    ), mock.patch.object(
        edp_utils, 'get_lims_adapter'
    ) as lims, mock.patch.object(
        edp_utils, 'Email'
    ) as email:
        profile_da.return_value.get_record.return_value = PROFILE
        singlecell.return_value.get_collection_handle.return_value.find_one.return_value = {
            '_id': ObjectId(),
            'components': COMPONENTS,
            'schema_name': 'EDP',
            'checklist_id': 'edp',
        }
        schemas_da.return_value.get_schema.return_value = SCHEMAS
        lims.return_value.submit_manifest.return_value = result
        returned = edp_utils.submit_lims_manifest_to_sapio(
            str(PROFILE['_id']), STUDY_ID
        )
    return returned, email.return_value.notify_lims_manifest_submitted


@pytest.mark.parametrize('status', ['success', 'warning'])
def test_a_submitted_manifest_is_emailed_with_the_manifest(status):
    result = {'status': status, 'record_id': 1}

    returned, notify_submitted = submit(result)

    assert returned == result
    notify_submitted.assert_called_once()
    kwargs = notify_submitted.call_args.kwargs
    assert notify_submitted.call_args.args == (PROFILE,)
    assert kwargs['batch_name'] == 'Batch 2: 2 x Tissue (Plate) - PIP-12'
    assert kwargs['study_id'] == STUDY_ID
    assert kwargs['sample_count'] == 2
    assert kwargs['result'] == result
    assert kwargs['manifest_file_name'] == MANIFEST_FILE_NAME
    assert load_workbook(BytesIO(kwargs['manifest'])).sheetnames == ['study', 'sample']


def test_a_failed_submission_is_not_emailed_about():
    _, notify_submitted = submit({'status': 'error', 'message': 'Sapio is down'})

    notify_submitted.assert_not_called()


def test_an_email_failure_does_not_change_the_submission_result():
    result = {'status': 'success', 'record_id': 1}
    with mock.patch.object(edp_utils, 'l'), mock.patch.object(
        edp_utils.Email, 'notify_lims_manifest_submitted', side_effect=RuntimeError
    ):
        returned = edp_utils.send_lims_manifest_submitted_email(
            PROFILE, BATCH, STUDY_ID, SCHEMAS, COMPONENTS, result
        )

    assert returned is None
