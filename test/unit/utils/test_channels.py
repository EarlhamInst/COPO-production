"""Unit tests for best-effort channel-layer notification.

A resubmission of ERR17892111 died on 24 Sep at register_project() ->
update_submission_status() -> notify_status_change(), because async_to_sync
raises RuntimeError when the calling thread already has an event loop. The
project had been registered; no run XML was ever sent. A cosmetic UI update
must not be able to abort an ENA submission.

To execute these tests, run: $ pytest test/unit/utils/test_channels.py
"""

import subprocess
import sys
from unittest import mock

import pytest

from common.utils.channels import send_to_group

GROUP = "submission_status_6a8579bc84a202f1f9a1ab34"
EVENT = {"type": "submission_status", "submission_id": "6aa40c4c42e0e1bebc53ca30"}


def _layer():
    layer = mock.MagicMock()
    layer.group_send = mock.MagicMock(name="group_send")
    return layer


def test_sends_the_event_and_reports_success():
    layer = _layer()
    sender = mock.MagicMock()

    assert send_to_group(layer, GROUP, EVENT, async_to_sync_fn=sender) is True

    sender.assert_called_once_with(layer.group_send)
    sender.return_value.assert_called_once_with(GROUP, EVENT)


def test_event_loop_conflict_is_swallowed():
    """The exact failure that aborted the resubmission."""

    def boom(_):
        raise RuntimeError(
            "You cannot use AsyncToSync in the same thread as an async event loop"
        )

    assert send_to_group(_layer(), GROUP, EVENT, async_to_sync_fn=boom) is False


def test_other_exceptions_are_swallowed_too():
    """A channel-layer outage must not abort a submission either."""

    def boom(_):
        raise ConnectionError("redis is unreachable")

    assert send_to_group(_layer(), GROUP, EVENT, async_to_sync_fn=boom) is False


@pytest.mark.parametrize(
    "layer, group",
    [
        (None, GROUP),
        (_layer(), ""),
        (None, ""),
    ],
)
def test_nothing_to_send_to_is_not_an_error(layer, group):
    sender = mock.MagicMock()

    assert send_to_group(layer, group, EVENT, async_to_sync_fn=sender) is False

    sender.assert_not_called()


# Run in its process because `gevent` changes `threading` for the entire process
GEVENT_WORKER = """
from gevent import monkey
monkey.patch_all()
import asyncio, gevent
from common.utils.channels import send_to_group

class Layer:
    received = 0
    async def group_send(self, group, event):
        await asyncio.sleep(0.01)
        Layer.received += 1

tasks = [gevent.spawn(send_to_group, Layer(), 'group', {}) for _ in range(20)]
gevent.joinall(tasks)
print(sum(task.value for task in tasks), Layer.received)
"""


def test_tasks_of_a_gevent_worker_do_not_lose_each_others_events():
    result = subprocess.run(
        [sys.executable, '-c', GEVENT_WORKER],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.stdout.split() == ['20', '20'], result.stderr


def test_the_turn_is_given_up_after_a_failure():
    with mock.patch('common.utils.channels._tasks_share_a_thread', return_value=True):
        failing = mock.MagicMock(side_effect=ConnectionError)
        sender = mock.MagicMock()

        assert send_to_group(_layer(), GROUP, EVENT, async_to_sync_fn=failing) is False
        assert send_to_group(_layer(), GROUP, EVENT, async_to_sync_fn=sender) is True
