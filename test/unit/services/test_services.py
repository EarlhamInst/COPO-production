'''Unit tests for the non-repository services in common/services/: the ToL
public name service, NCBI's Entrez API and the Local Contexts Hub. OLS is
covered by test/unit/validators/test_validator_helpers.py.

To execute these tests, run: $ pytest test/unit/services/test_services.py
'''

import http.client
import urllib.error
from unittest import mock

import pytest
import requests

from common.services import local_contexts_hub, ncbi, tol_name_service

# --- ToL public name service ---


@pytest.fixture
def name_service():
    with mock.patch.object(
        tol_name_service.requests, 'post'
    ) as post, mock.patch.object(tol_name_service, 'logger'), mock.patch.object(
        tol_name_service, 'public_name_service', 'https://id.example.org/api/v3/'
    ), mock.patch.object(
        tol_name_service, 'API_KEY', 'key'
    ):
        yield post


SAMPLES = [{'requested_taxonomy_id': 9606, 'specimen_id': 'SPEC1'}]


def test_an_empty_request_does_not_call_the_service(name_service):
    assert tol_name_service.query_public_name_service([]) == []
    name_service.assert_not_called()


def test_public_names_are_requested_with_the_api_token(name_service):
    name_service.return_value = mock.Mock(
        status_code=200, content=b'{"data": [{"id": "mHomSap1"}]}'
    )

    assert tol_name_service.query_public_name_service(SAMPLES) == [{'id': 'mHomSap1'}]
    kwargs = name_service.call_args.kwargs
    assert kwargs['url'] == 'https://id.example.org/api/v3/request/create'
    assert kwargs['json'] == SAMPLES
    assert kwargs['headers'] == {'token': 'key'}


@pytest.mark.parametrize(
    'outcome',
    [mock.Mock(status_code=500, text='down'), requests.ConnectionError('refused')],
    ids=['service_error', 'unreachable'],
)
def test_a_failed_request_returns_no_names(name_service, outcome):
    if isinstance(outcome, Exception):
        name_service.side_effect = outcome
    else:
        name_service.return_value = outcome

    assert tol_name_service.query_public_name_service(SAMPLES) == []


def test_both_dtol_apps_use_the_shared_name_service():
    from src.apps.copo_dtol_submission.utils import Dtol_Submission
    from src.apps.copo_dtol_upload.utils import Dtol_Spreadsheet

    shared = tol_name_service.query_public_name_service
    assert Dtol_Submission.query_public_name_service is shared
    assert Dtol_Spreadsheet.query_public_name_service is shared


# --- NCBI Entrez ---


@pytest.fixture
def entrez():
    with mock.patch.object(
        ncbi.Entrez, 'read', side_effect=lambda handle: handle
    ) as read, mock.patch.object(ncbi.time, 'sleep') as sleep, mock.patch.object(
        ncbi, 'logger'
    ):
        yield read, sleep


def test_entrez_call_passes_the_arguments_and_reads_the_result(entrez):
    efetch = mock.Mock(__name__='efetch', return_value={'TaxId': '9606'})

    assert ncbi.entrez_call(efetch, db='Taxonomy', id='9606') == {'TaxId': '9606'}
    efetch.assert_called_once_with(db='Taxonomy', id='9606')


@pytest.mark.parametrize(
    'error',
    [
        http.client.RemoteDisconnected('closed'),
        urllib.error.URLError('reset'),
        ConnectionError('reset'),
    ],
)
def test_entrez_call_retries_a_dropped_connection(entrez, error):
    _, sleep = entrez
    esearch = mock.Mock(__name__='esearch', side_effect=[error, {'IdList': ['9606']}])

    assert ncbi.entrez_call(esearch, db='Taxonomy', term='Homo sapiens') == {
        'IdList': ['9606']
    }
    sleep.assert_called_once()


def test_entrez_call_raises_after_three_failures(entrez):
    esearch = mock.Mock(__name__='esearch', side_effect=ConnectionError('reset'))

    with pytest.raises(ConnectionError):
        ncbi.entrez_call(esearch, term='x')
    assert esearch.call_count == 3


def test_entrez_call_does_not_retry_other_errors(entrez):
    esearch = mock.Mock(__name__='esearch', side_effect=ValueError('bad query'))

    with pytest.raises(ValueError):
        ncbi.entrez_call(esearch, term='x')
    assert esearch.call_count == 1


# --- Local Contexts Hub ---


def test_local_contexts_hub_project_lookup():
    with mock.patch.object(
        local_contexts_hub.requests,
        'get',
        return_value=mock.Mock(content=b'{"unique_id": "p1", "notice": []}'),
    ) as get, mock.patch('builtins.print'):
        assert local_contexts_hub.query_local_contexts_hub('p1') == {
            'unique_id': 'p1',
            'notice': [],
        }

    assert get.call_args.args[0] == 'https://localcontextshub.org/api/v1/projects/p1'
    assert (
        get.call_args.kwargs['timeout'] == local_contexts_hub.LOCAL_CONTEXTS_HUB_TIMEOUT
    )
