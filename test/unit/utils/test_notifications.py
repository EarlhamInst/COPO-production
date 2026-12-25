'''
To execute these tests, run: $ pytest test/unit/utils/test_notifications.py
'''

import asyncio
import json
from unittest import mock

import pytest

from common.utils import notifications
from src.apps.copo_core.consumers import DtolConsumer


@pytest.mark.parametrize('arguments, dots', [({}, 3), ({'max_ellipsis_length': 0}, 0)])
def test_dtol_consumer_can_send_notify_frontend_events(arguments, dots):
    with mock.patch.object(notifications, 'send_to_group') as send_to_group:
        notifications.notify_frontend(
            action='info', msg='Loading', html_id='sample_info', **arguments
        )
    _, group_name, event = send_to_group.call_args.args
    assert group_name == 'dtol_status'

    consumer = DtolConsumer()
    consumer.send = mock.AsyncMock()
    asyncio.run(consumer.msg(event))

    message = json.loads(consumer.send.call_args.kwargs['text_data'])
    assert message['message'] == 'Loading'
    assert message['max_ellipsis_length'] == dots


@pytest.mark.parametrize(
    'checklist_id, page',
    [
        ('ERC000053', 'read_status'),
        ('COPO_FAANG', 'read_status'),
        ('read', 'read_status'),
        ('ERT000002', 'tagged_seq_status'),
    ],
)
def test_checklist_events_go_to_the_page_that_uses_the_checklist(checklist_id, page):
    with mock.patch.object(notifications, 'send_to_group') as send_to_group:
        notifications.notify_ena_object_status(
            data={'profile_id': 'abc'}, checklist_id=checklist_id
        )
    assert send_to_group.call_args.args[1] == f'{page}_abc'
