'''Unit tests for the JSON encoder shared by COPO's JSON responses

`JsonEncoder` replaced `jsonpickle.encode(data, unpicklable=False)`.
The expected values of `test_values_are_encoded_as_they_were` were recorded
from jsonpickle 4.1.4 so that the responses stay the same.

To execute these tests, run: $ pytest test/unit/utils/test_json_encoder.py
'''

import json
from collections import OrderedDict
from datetime import date, datetime, time, timezone
from decimal import Decimal
from unittest import mock

import numpy as np
import pandas as pd
import pytest
from bson import Int64, ObjectId
from django.http import JsonResponse
from django.test import RequestFactory
from django.utils.safestring import mark_safe
from rest_framework.test import APIRequestFactory, force_authenticate

from common.utils import json_encoder
from common.utils.json_encoder import JsonEncoder
from src.apps.api.views import profile as api_profile_views
from src.apps.copo_core import views as core_views
from src.apps.copo_profile import views as profile_views

OBJECT_ID = ObjectId('6a8579bc84a202f1f9a1ab34')
OBJECT_ID_JSON = '{"py/b64": "aoV5vISiAvH5oas0"}'
NOW = datetime(2026, 1, 2, 3, 4, 5, 678)
SHARED = {'x': 1}


def encode(value):
    return json.dumps(value, cls=JsonEncoder)


# -- Values encoded as before --


@pytest.mark.parametrize(
    'value, expected',
    [
        ('text', '"text"'),
        ('é</b>', '"\\u00e9</b>"'),
        (1, '1'),
        (1.5, '1.5'),
        (float('nan'), 'NaN'),
        (True, 'true'),
        (None, 'null'),
        ({}, '{}'),
        ([], '[]'),
        ((1, 2), '[1, 2]'),
        ({1}, '[1]'),
        (b'abc', '{"py/b64": "YWJj"}'),
        (b'\xff', '{"py/b64": "/w=="}'),
        (OBJECT_ID, OBJECT_ID_JSON),
        (NOW, '"2026-01-02T03:04:05.000678"'),
        (NOW.replace(tzinfo=timezone.utc), '"2026-01-02T03:04:05.000678+00:00"'),
        (date(2026, 1, 2), '"2026-01-02"'),
        (time(1, 2), '"01:02:00"'),
        (OrderedDict(b=1, a=2), '{"b": 1, "a": 2}'),
        ([SHARED, SHARED], '[{"x": 1}, {"x": 1}]'),
        ({'a': [{'_id': OBJECT_ID}]}, '{"a": [{"_id": %s}]}' % OBJECT_ID_JSON),
        # Keys that are not strings
        ({1: 'a'}, '{"1": "a"}'),
        ({1.5: 'a'}, '{"1.5": "a"}'),
        ({None: 'a'}, '{"null": "a"}'),
        ({True: 'a'}, '{"True": "a"}'),
        ({(1, 2): 'a'}, '{"(1, 2)": "a"}'),
        ({OBJECT_ID: 'a'}, '{"ObjectId(\'6a8579bc84a202f1f9a1ab34\')": "a"}'),
    ],
)
def test_values_are_encoded_as_they_were(value, expected):
    assert encode(value) == expected


# -- Values that jsonpickle encoded as its internal details --


@pytest.mark.parametrize(
    'value, expected',
    [
        (mark_safe('<b>'), '"<b>"'),
        (Int64(5), '5'),
        (np.float64(1.5), '1.5'),
        (pd.Timestamp(NOW), '"2026-01-02T03:04:05.000678"'),
        (pd.NaT, 'null'),
    ],
)
def test_values_are_encoded_without_python_details(value, expected):
    assert encode(value) == expected


def test_a_value_that_cannot_be_encoded_is_null_and_logged():
    with mock.patch.object(json_encoder, 'logger') as logger:
        assert encode({'a': Decimal('1.5'), 'b': 2}) == '{"a": null, "b": 2}'

    assert 'Decimal' in logger.error.call_args.args[0]


# -- Responses --


def test_a_json_response_uses_the_encoder():
    response = JsonResponse({'_id': OBJECT_ID}, encoder=JsonEncoder)

    assert response.status_code == 200
    assert response['Content-Type'] == 'application/json'
    assert response.content.decode() == '{"_id": %s}' % OBJECT_ID_JSON


def request(path='/', method='get', **data):
    made = getattr(RequestFactory(), method)(path, data)
    made.user = mock.Mock(id=1, is_authenticated=True)
    made.session = {'profile_id': 'p1'}
    made.resolver_match = mock.Mock(view_name='copo:view')
    return made


@pytest.mark.parametrize('views', [core_views, profile_views])
def test_profile_counts_are_returned(views):
    with mock.patch.object(views, 'ProfileInfo') as info:
        info.return_value.get_counts.return_value = {'sample': 3}
        response = views.get_profile_counts(request())

    assert json.loads(response.content) == {'sample': 3}


def test_component_searches_are_returned():
    found = {'result': [{'accession': 'a1', 'label': 'Label'}], 'message': 'success'}

    with mock.patch.object(core_views, 'COPOLookup') as lookup:
        lookup.return_value.broker_component_search.return_value = found
        response = core_views.search_copo_components(request(q='a'), 'study_lookup')

    assert json.loads(response.content) == found


def test_sequencing_centres_are_returned_as_a_list_of_records():
    centres = [{'id': 1, 'name': 'EI', 'label': 'Earlham Institute'}]

    with mock.patch.object(profile_views, 'SequencingCentre') as model:
        model.objects.values.return_value = centres
        response = profile_views.get_sequencing_centres(request())

    assert json.loads(response.content) == centres


def test_a_profile_that_cannot_be_edited_with_the_api_returns_the_feedback():
    context = {'action_feedback': {'status': 'error', 'message': 'Not saved'}}
    made = APIRequestFactory().put('/', {'title': 'T'}, format='json')
    made.session = {}
    made.resolver_match = mock.Mock(view_name='api:profile')
    force_authenticate(made, user=mock.Mock(id=1, is_authenticated=True))

    with mock.patch.object(api_profile_views, 'BrokerDA') as broker, mock.patch.object(
        core_views, 'get_group_membership_as_string', return_value=[]
    ), mock.patch.object(core_views, 'Profile'), mock.patch.object(
        core_views, 'ProfileType'
    ) as profile_type, mock.patch.object(
        core_views, 'User'
    ) as user, mock.patch.object(
        api_profile_views, 'Profile'
    ):
        # The profile belongs to the user who edits it
        profile_type.objects.get.return_value.is_permission_required = False
        user.objects.get.return_value.id = 1
        broker.return_value.do_save_edit.return_value = context
        response = api_profile_views.api_profile(made, profile_id=str(OBJECT_ID))

    assert response.status_code == 400
    assert json.loads(response.content) == context
