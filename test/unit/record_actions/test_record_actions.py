"""
Apps add their own record actions (tasks posted to `copo_forms`) with
`register_record_action`, so COPO's own action list names none of them.

To execute these tests, run: $ pytest test/unit/record_actions/test_record_actions.py
"""

import json
from unittest import mock

import pytest
from django.test import RequestFactory

from common.exceptions.service_unavailable_error import ServiceUnavailableError
from src.apps.copo_core import record_actions, views


@pytest.fixture(autouse=True)
def no_registered_actions():
    with mock.patch.dict(record_actions.RECORD_ACTIONS, clear=True):
        yield


def post(task):
    request = RequestFactory().post(
        '/copo/copo_forms/',
        {'task': task, 'component': 'schema_records', 'study_id': 'S1'},
    )
    request.user = mock.Mock(id=1, is_authenticated=True)
    # With no profile in the session, the page access check lets the request through
    request.session = {}
    request.resolver_match = mock.Mock(view_name='copo:copo_forms')
    with mock.patch.object(views, 'DAComponent'), mock.patch.object(
        views, 'da_dict', {}
    ), mock.patch.object(views, 'get_group_membership_as_string', return_value=[]):
        return views.copo_forms(request)


def test_a_registered_action_runs_with_the_requests_broker():
    def submit(broker):
        broker.context['action_feedback'] = {
            'status': 'success',
            'message': broker.request_dict['study_id'],
        }
        return broker.context

    record_actions.register_record_action('submit_somewhere', submit)

    response = post('submit_somewhere')

    assert json.loads(response.content)['action_feedback']['message'] == 'S1'


def test_an_unknown_task_does_nothing():
    assert json.loads(post('nothing_registered').content) == {}


def test_an_app_cannot_replace_a_copo_action():
    handler = mock.Mock()
    record_actions.register_record_action('check_blank_manifest', handler)

    with mock.patch.object(views.BrokerDA, 'do_check_blank_manifest', return_value={}):
        post('check_blank_manifest')

    handler.assert_not_called()


def test_a_service_error_in_a_registered_action_is_reported():
    def unavailable(broker):
        raise ServiceUnavailableError('The service is down.')

    record_actions.register_record_action('submit_somewhere', unavailable)

    feedback = json.loads(post('submit_somewhere').content)['action_feedback']

    assert feedback['status'] == 'error'
    assert 'The service is down.' in feedback['message']


def test_a_handler_must_be_callable():
    with pytest.raises(TypeError):
        record_actions.register_record_action('broken', 'not callable')
