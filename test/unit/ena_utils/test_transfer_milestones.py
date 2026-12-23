'''Unit tests for data file transfer milestones i.e. started, resumed,
completed and failed uploads of data files to ENA.

Milestones are stored as `StatusMessage` records in PostgreSQL so that users who
return to COPO can see what happened to their uploads. The latest one is
shown in the notifications popover in the top navigation bar and the
latest ones of a profile are shown under the `Info` tab in the sidebar.

They are deleted 30 days after they are stored.

To execute these tests, run: $ pytest test/unit/ena_utils/test_transfer_milestones.py
'''

import inspect
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

import pytest
from bson import ObjectId
from django.contrib.auth.models import AnonymousUser

from common.repositories.ena.upload import file_transfer as ft
from src.apps.copo_core import custom_context_template, tasks, views
from src.apps.copo_core.models import StatusMessage

Event = StatusMessage.Event

OWNER_ID = 7
PROFILE_ID = '6a8579bc84a202f1f9a1ab34'
SUBMISSION_ID = '6b0990beffbf6ab39805ca8a'
LOCAL_PATH = '/copo/local_uploads/6a8579bc/run1.fastq.gz'
NOW = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)


def transfer_record(**fields):
    return {
        '_id': ObjectId(),
        'profile_id': PROFILE_ID,
        'submission_id': SUBMISSION_ID,
        'local_path': LOCAL_PATH,
        'remote_path': f'{SUBMISSION_ID}/reads/',
        **fields,
    }


def recorded(record_transfer_milestone):
    # The (event, detail) of each milestone recorded
    return [
        (call.args[1], call.kwargs.get('detail', ''))
        for call in record_transfer_milestone.call_args_list
    ]


# -- Recording a milestone --


@pytest.fixture
def status_messages():
    with mock.patch.object(ft.StatusMessage, 'objects') as objects:
        yield objects


@pytest.fixture
def profile():
    with mock.patch.object(ft, 'Profile') as Profile:
        Profile.return_value.get_record.return_value = {'user_id': OWNER_ID}
        yield Profile


def test_a_milestone_is_stored_for_the_profiles_owner(status_messages, profile):
    ft.record_transfer_milestone(
        PROFILE_ID, Event.FAILED, LOCAL_PATH, 'curl exit 28', SUBMISSION_ID
    )

    profile.return_value.get_record.assert_called_once_with(ObjectId(PROFILE_ID))
    status_messages.create.assert_called_once_with(
        message_owner_id=OWNER_ID,
        profile_id=PROFILE_ID,
        submission_id=SUBMISSION_ID,
        event=Event.FAILED,
        message='run1.fastq.gz: curl exit 28',  # The file name, not its path
    )


def test_a_milestone_without_a_detail_or_submission(status_messages, profile):
    ft.record_transfer_milestone(PROFILE_ID, Event.STARTED, LOCAL_PATH)

    stored = status_messages.create.call_args.kwargs
    assert stored['message'] == 'run1.fastq.gz'
    assert stored['submission_id'] is None


def test_no_milestone_is_stored_without_a_profile(status_messages, profile):
    ft.record_transfer_milestone('', Event.STARTED, LOCAL_PATH)

    profile.assert_not_called()
    status_messages.create.assert_not_called()


def test_a_milestone_that_cannot_be_stored_does_not_stop_the_transfer(
    status_messages, profile
):
    status_messages.create.side_effect = Exception('PostgreSQL is down')

    with mock.patch.object(ft, 'logger') as logger:
        ft.record_transfer_milestone(PROFILE_ID, Event.COMPLETED, LOCAL_PATH)

    logger.error.assert_called_once()


# -- Uploads to ENA --


@pytest.fixture
def upload():
    with mock.patch.multiple(
        ft,
        record_transfer_milestone=mock.DEFAULT,
        transfer_to_ena=mock.DEFAULT,
        mark_complete=mock.DEFAULT,
        reset_status_counter=mock.DEFAULT,
        _resolve_transfer_credentials=mock.DEFAULT,
        EnaFileTransfer=mock.DEFAULT,
    ) as mocks:
        mocks['_resolve_transfer_credentials'].return_value = None
        handle = mocks['EnaFileTransfer'].return_value.get_collection_handle
        handle.return_value.find.return_value = []
        yield mocks


def test_the_first_upload_is_started_then_completed(upload):
    upload['transfer_to_ena'].return_value = True
    tx = transfer_record()

    ft.to_ena(mock.Mock(), tx)

    assert recorded(upload['record_transfer_milestone']) == [
        (Event.STARTED, ''),
        (Event.COMPLETED, ''),
    ]
    upload['mark_complete'].assert_called_once_with(tx)
    # The submission is passed on so that the FTP upload can record it
    upload['transfer_to_ena'].assert_called_once_with(
        tx['remote_path'],
        [LOCAL_PATH],
        profile_id=PROFILE_ID,
        submission_id=SUBMISSION_ID,
    )


def test_a_retried_upload_is_resumed_with_its_attempt(upload):
    upload['transfer_to_ena'].return_value = True

    ft.to_ena(mock.Mock(), transfer_record(failure_count=2))

    assert recorded(upload['record_transfer_milestone']) == [
        (Event.RESUMED, 'attempt 3'),
        (Event.COMPLETED, ''),
    ]


def test_a_failed_upload_is_not_completed(upload):
    upload['transfer_to_ena'].return_value = False
    tx = transfer_record()

    ft.to_ena(mock.Mock(), tx)

    # The failure itself is recorded by the FTP upload, which knows why it failed
    assert recorded(upload['record_transfer_milestone']) == [(Event.STARTED, '')]
    upload['reset_status_counter'].assert_called_once_with(tx, user=None)
    upload['mark_complete'].assert_not_called()


# -- FTP upload failures --


@pytest.fixture
def ftp():
    with mock.patch.multiple(
        ft,
        record_transfer_milestone=mock.DEFAULT,
        _notify_transfer_method=mock.DEFAULT,
        _notify_transfer_progress=mock.DEFAULT,
        logger=mock.DEFAULT,
    ) as mocks, mock.patch.object(ft, 'subprocess') as subprocess:
        process = subprocess.Popen.return_value
        process.stderr.read.return_value = b''  # curl has finished
        process.stdout.read.return_value = b''
        process.poll.return_value = 0
        process.wait.return_value = 0
        mocks['subprocess'] = subprocess
        mocks['process'] = process
        yield mocks


def upload_with_ftp():
    return ft._do_ftp_transfers(
        f'ftp://webin2.ebi.ac.uk/{SUBMISSION_ID}/reads/',
        [LOCAL_PATH],
        '/tmp/netrc',
        SUBMISSION_ID,
        PROFILE_ID,
    )


def test_a_successful_ftp_upload_records_no_failure(ftp):
    assert upload_with_ftp() is True
    ftp['record_transfer_milestone'].assert_not_called()


@pytest.mark.parametrize('exit_code', [28, 55])
def test_curls_exit_code_is_recorded_when_an_ftp_upload_fails(ftp, exit_code):
    ftp['process'].poll.return_value = exit_code
    ftp['process'].wait.return_value = exit_code

    assert upload_with_ftp() is False
    ftp['record_transfer_milestone'].assert_called_once_with(
        PROFILE_ID, Event.FAILED, LOCAL_PATH, f'curl exit {exit_code}', SUBMISSION_ID
    )


def test_an_ftp_upload_that_cannot_start_is_recorded(ftp):
    ftp['subprocess'].Popen.side_effect = OSError('curl is not installed')

    assert upload_with_ftp() is False
    ftp['record_transfer_milestone'].assert_called_once_with(
        PROFILE_ID, Event.FAILED, LOCAL_PATH, 'could not start curl', SUBMISSION_ID
    )


def test_an_ftp_upload_that_times_out_is_recorded(ftp):
    with mock.patch.object(ft, 'ENA_UPLOAD_TIMEOUT_SECONDS', -1):
        assert upload_with_ftp() is False

    ftp['process'].kill.assert_called_once()
    ftp['record_transfer_milestone'].assert_called_once_with(
        PROFILE_ID, Event.FAILED, LOCAL_PATH, 'timed out', SUBMISSION_ID
    )


def test_an_unexpected_ftp_error_is_recorded_without_its_details(ftp):
    ftp['process'].stderr.read.side_effect = RuntimeError('broken pipe at 0x7f3a')

    assert upload_with_ftp() is False
    ftp['record_transfer_milestone'].assert_called_once_with(
        PROFILE_ID, Event.FAILED, LOCAL_PATH, 'unexpected error', SUBMISSION_ID
    )


# -- Transfers that are given up on --


@pytest.fixture
def give_up():
    with mock.patch.multiple(
        ft,
        record_transfer_milestone=mock.DEFAULT,
        _notify_transfer=mock.DEFAULT,
        EnaFileTransfer=mock.DEFAULT,
    ) as mocks:
        yield mocks


def test_a_transfer_given_up_on_is_recorded_without_a_user(give_up):
    tx = transfer_record()

    ft.mark_failed(tx, reason='Exceeded 5 consecutive failures')

    give_up['record_transfer_milestone'].assert_called_once_with(
        PROFILE_ID,
        Event.FAILED,
        LOCAL_PATH,
        detail='Exceeded 5 consecutive failures. Resubmit to retry',
        submission_id=SUBMISSION_ID,
    )
    assert tx['status'] == 'failed'
    give_up['_notify_transfer'].assert_called_once()
    assert give_up['_notify_transfer'].call_args.kwargs == {'action': 'error'}


def test_a_transfer_given_up_on_without_a_reason(give_up):
    ft.mark_failed(transfer_record())

    detail = give_up['record_transfer_milestone'].call_args.kwargs['detail']
    assert detail == 'Resubmit to retry'


# -- Deleting milestones after 30 days --


def test_milestones_older_than_30_days_are_deleted(status_messages):
    status_messages.filter.return_value.delete.return_value = (4, {})

    with mock.patch.object(ft, 'logger'):
        deleted = ft.prune_transfer_milestones(NOW)

    assert deleted == 4
    status_messages.filter.assert_called_once_with(created__lt=NOW - timedelta(days=30))


def test_milestones_are_deleted_30_days_before_now_by_default(status_messages):
    status_messages.filter.return_value.delete.return_value = (0, {})

    with mock.patch('django.utils.timezone.now', return_value=NOW), mock.patch.object(
        ft, 'logger'
    ):
        ft.prune_transfer_milestones()

    status_messages.filter.assert_called_once_with(created__lt=NOW - timedelta(days=30))


def test_milestones_are_deleted_on_every_instance_during_housekeeping():
    with mock.patch.object(tasks, 'safe_execute') as safe_execute, mock.patch.object(
        tasks, 'logger'
    ):
        tasks.process_housekeeping.run()

    assert mock.call(tasks.prune_transfer_milestones) in safe_execute.call_args_list


# -- The notifications popover --


def request_from():
    # A request from a logged in user
    return SimpleNamespace(user=SimpleNamespace(is_authenticated=True))


@pytest.fixture
def latest():
    # The latest milestone of the user
    with mock.patch.object(custom_context_template, 'StatusMessage') as model:
        yield model.objects.filter.return_value.order_by.return_value.first, model


def test_the_latest_milestone_is_shown(latest):
    first, model = latest
    first.return_value = SimpleNamespace(
        get_event_display=lambda: 'Failed',
        message='run1.fastq.gz: curl exit 28',
        created=NOW,
    )
    request = request_from()

    context = custom_context_template.latest_message(request)

    assert context == {
        'latest_message': 'Failed: run1.fastq.gz: curl exit 28',
        'created': NOW,
    }
    # Messages stored before milestones were added have no event
    model.objects.filter.assert_called_once_with(
        message_owner=request.user, event__isnull=False
    )
    model.objects.filter.return_value.order_by.assert_called_once_with('-created')


def test_a_user_without_milestones_is_told_so(latest):
    first, _ = latest
    first.return_value = None

    assert custom_context_template.latest_message(request_from()) == {
        'latest_message': 'No file transfers yet',
        'created': '',
    }


def test_no_status_message_is_given_to_users_who_are_not_logged_in(latest):
    # Logged out users have no bell in the top navigation bar so, no
    # `latest_message` or `created` is given and the popover is left empty.
    # Their uploads carry on: milestones are stored for the profile's
    # owner and shown when they log in again
    _, model = latest
    request = SimpleNamespace(user=AnonymousUser())

    context = custom_context_template.latest_message(request)

    assert context == {}
    assert 'latest_message' not in context and 'created' not in context
    model.objects.filter.assert_not_called()  # No query is made for them


# -- The submission page --


def undecorated_view():
    # `web_page_access_checker` does not use functools.wraps, so take the
    # view function from its closure
    access_checker = inspect.unwrap(views.get_transfer_milestones)
    [view] = [
        cell.cell_contents
        for cell in access_checker.__closure__
        if getattr(cell.cell_contents, '__name__', '') == 'get_transfer_milestones'
    ]
    return view


def test_only_users_who_can_see_the_profile_can_see_its_milestones():
    access_checker = inspect.unwrap(views.get_transfer_milestones)

    assert access_checker.__name__ == 'verify_view_access'


def test_a_profiles_latest_milestones_are_listed_oldest_first():
    newest = SimpleNamespace(
        get_event_display=lambda: 'Completed',
        message='run1.fastq.gz',
        created=NOW,
    )
    oldest = SimpleNamespace(
        get_event_display=lambda: 'Started',
        message='run1.fastq.gz',
        created=NOW - timedelta(hours=5),
    )

    with mock.patch.object(views, 'StatusMessage') as model:
        latest = model.objects.filter.return_value.order_by.return_value
        latest.__getitem__.return_value = [newest, oldest]
        response = undecorated_view()(mock.Mock(), profile_id=PROFILE_ID)

    model.objects.filter.assert_called_once_with(
        profile_id=PROFILE_ID, event__isnull=False
    )
    model.objects.filter.return_value.order_by.assert_called_once_with('-created')
    latest.__getitem__.assert_called_once_with(slice(None, 50))
    assert json.loads(response.content) == {
        'milestones': [
            {
                'label': 'Started',
                'message': 'run1.fastq.gz',
                'created': (NOW - timedelta(hours=5)).isoformat(),
            },
            {
                'label': 'Completed',
                'message': 'run1.fastq.gz',
                'created': NOW.isoformat(),
            },
        ]
    }
