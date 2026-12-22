'''Unit tests for fetch_public_records_xml, which the ENA record synchroniser uses
to get many samples at once from the ENA Browser API.

To execute these tests, run: $ pytest test/unit/ena_utils/test_fetch_public_records_xml.py
'''

from unittest import mock

import pytest
import requests

from common.repositories.ena import samples


@pytest.fixture(autouse=True)
def no_sleep():
    with mock.patch.object(samples.time, 'sleep') as sleep, mock.patch.object(
        samples, 'logger'
    ):
        yield sleep


def test_accessions_are_posted_with_the_browser_options():
    response = mock.Mock(status_code=200)
    with mock.patch.object(samples.requests, 'post', return_value=response) as post:
        assert samples.fetch_public_records_xml(['SAMEA1', 'SAMEA2']) is response

    payload = post.call_args.kwargs['json']
    assert payload['accessions'] == ['SAMEA1', 'SAMEA2']
    assert payload['expanded'] is True
    assert post.call_args.kwargs['timeout'] == 30


def test_a_dropped_connection_is_retried(no_sleep):
    response = mock.Mock(status_code=200)
    with mock.patch.object(
        samples.requests,
        'post',
        side_effect=[requests.exceptions.ConnectionError('reset'), response],
    ):
        assert samples.fetch_public_records_xml(['SAMEA1']) is response

    no_sleep.assert_called_once_with(1)


def test_the_last_network_error_is_raised_when_every_attempt_fails():
    # Used to end with a bare `raise`, which raised RuntimeError instead
    error = requests.exceptions.ReadTimeout('slow')
    with mock.patch.object(samples.requests, 'post', side_effect=error) as post:
        with pytest.raises(requests.exceptions.ReadTimeout):
            samples.fetch_public_records_xml(['SAMEA1'], retries=3)

    assert post.call_count == 3
