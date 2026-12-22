'''Unit tests for the ascp command to upload sample images to the BioImage Archive.

The BioImage Archive's Aspera server is not ENA's: it keeps port 33001 and the
asperaweb_id_dsa.openssh key, which ENA uploads no longer use.

To execute these tests, run: $ pytest test/unit/dtol_upload/test_bioimage_aspera_cmd.py
'''

from unittest import mock

import pytest

from common.repositories.bioimage import upload as bioimage_repo
from common.repositories.shared import aspera
from src.apps.copo_dtol_submission.utils import Dtol_Bioimage_Submission as bioimage

BIOIMAGE_SERVER = 'fake-upload@bioimage.example.org'
PASSWORD = 'bioimage-s3cret'


@pytest.fixture
def ascp_call():
    '''Run upload_bioimages_with_aspera with ascp mocked; return (cmd, kwargs).'''
    with mock.patch.object(
        aspera.subprocess, 'check_output', return_value=b'Completed'
    ) as check_output, mock.patch.object(aspera, 'logger'), mock.patch.object(
        bioimage_repo, 'BIOIMAGE_UPLOAD_PASSWORD', PASSWORD
    ), mock.patch.object(
        bioimage_repo, 'BIOIMAGE_SERVER', BIOIMAGE_SERVER
    ), mock.patch.object(
        bioimage_repo, 'BIOIMAGE_UPLOAD_PATH', 'upload/path'
    ):
        assert bioimage.upload_bioimages_with_aspera() == (0, 'Completed')
        call = check_output.call_args
        yield call.args[0], call.kwargs


def test_bioimage_upload_keeps_port_33001_and_the_dsa_key(ascp_call):
    cmd, _ = ascp_call

    assert cmd[cmd.index('-P') + 1] == '33001'
    assert cmd[cmd.index('-i') + 1].endswith('/etc/asperaweb_id_dsa.openssh')
    assert cmd[cmd.index('-l') + 1] == '50M'


def test_bioimage_upload_moves_sent_images_to_the_archive(ascp_call):
    cmd, _ = ascp_call

    assert cmd[cmd.index('--move-after-transfer') + 1] == bioimage.BIOIMAGE_ARCHIVE


def test_bioimage_upload_sends_every_folder_to_the_server(ascp_call):
    cmd, _ = ascp_call

    folders = list(bioimage.BIOIMAGE_SENT.values())
    assert cmd[-len(folders) - 1 : -1] == folders
    assert cmd[-1] == f'{BIOIMAGE_SERVER}:upload/path'


def test_bioimage_password_is_not_on_the_command_line(ascp_call):
    cmd, kwargs = ascp_call

    assert kwargs['env']['ASPERA_SCP_PASS'] == PASSWORD
    assert PASSWORD not in ' '.join(cmd)
    assert 'shell' not in kwargs
    assert kwargs['timeout'] is None


AUTH_FAILED_OUTPUT = 'Session Stop (Error: failed to authenticate)\nascp: failed to authenticate, exiting.\n'


@pytest.fixture
def bioimage_upload(tmp_path):
    '''Run process_bioimage_pending_submission with one image waiting to be sent.

    Returns a function taking ascp's (return_code, output), and returning mocks of
    the submission collection and notify_frontend.
    '''
    sent = tmp_path / 'COPO'
    sent.mkdir()
    (sent / 'SAMEA1_1.jpg').write_bytes(b'image')
    submissions = [
        {
            '_id': 'complete_sub',
            'profile_id': 'p1',
            'dtol_specimen': [],
            'dtol_samples': [],
        },
        {
            '_id': 'pending_sub',
            'profile_id': 'p2',
            'dtol_specimen': [],
            'dtol_samples': ['s1'],
        },
    ]

    def run(return_code, output):
        with mock.patch.object(
            bioimage, 'BIOIMAGE_SENT', {'copo_specimen': str(sent)}
        ), mock.patch.object(bioimage, 'Submission') as submission, mock.patch.object(
            bioimage, 'Source'
        ), mock.patch.object(
            bioimage, 'notify_frontend'
        ) as notify, mock.patch.object(
            bioimage, 'logger'
        ), mock.patch.object(
            bioimage, 'upload_bioimages_with_aspera', return_value=(return_code, output)
        ):
            submission.return_value.get_bioimage_pending_submission.return_value = (
                submissions
            )
            bioimage.process_bioimage_pending_submission()
        collection = submission.return_value.get_collection_handle.return_value
        updates = {
            call.args[0]['_id']['$in'][0]: call.args[1]
            for call in collection.update_many.call_args_list
            if call.args[0]['_id']['$in']
        }
        return updates, notify

    return run


def test_failed_login_stops_hourly_retries_and_tells_the_user(bioimage_upload):
    updates, notify = bioimage_upload(1, AUTH_FAILED_OUTPUT)

    complete = updates['complete_sub']['$set']
    assert complete['dtol_status'] == bioimage.BIOIMAGE_ERROR_STATUS
    assert 'failed to authenticate' in complete['bioimage_error']
    # Samples still to send are not held up by the image upload
    assert updates['pending_sub']['$set']['dtol_status'] == 'pending'
    # dtol_specimen is kept so the images are sent again later
    assert 'dtol_specimen' not in complete
    errors = [c.kwargs for c in notify.call_args_list if c.kwargs['action'] == 'error']
    assert {e['data']['profile_id'] for e in errors} == {'p1', 'p2'}
    assert all('failed to authenticate' in e['msg'] for e in errors)


def test_other_upload_failures_are_left_to_retry(bioimage_upload):
    updates, _ = bioimage_upload(1, 'ascp: failed to open TCP connection, exiting.\n')

    # Nothing is changed, so the submission stays 'bioimage_sending' and is retried
    assert updates == {}


def test_successful_upload_clears_an_earlier_login_error(bioimage_upload):
    updates, _ = bioimage_upload(0, 'Completed')

    assert updates['complete_sub']['$set']['dtol_status'] == 'complete'
    assert updates['complete_sub']['$unset'] == {'bioimage_error': ''}
    assert updates['pending_sub']['$unset'] == {'bioimage_error': ''}
