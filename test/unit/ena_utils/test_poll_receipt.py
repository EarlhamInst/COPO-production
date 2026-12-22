'''Unit tests for poll_receipt, which polls an async ENA submission once.

To execute these tests, run: $ pytest test/unit/ena_utils/test_poll_receipt.py
'''

from unittest import mock

import pytest

from common.repositories.ena import receipts

HREF = 'https://ena.example.org/submit/poll/1'
RECEIPT = '<RECEIPT success="true"/>'


@pytest.fixture
def poll():
    '''Run poll_receipt with ENA's answer mocked; return (result, on_error, on_http_error).'''

    def run(status_code, text=RECEIPT, on_receipt=lambda tree: tree.get('success')):
        response = mock.Mock(status_code=status_code, text=text, content=text.encode())
        on_error, on_http_error = mock.Mock(), mock.Mock()
        with mock.patch.object(
            receipts, 'poll', return_value=response
        ), mock.patch.object(receipts, 'logger'):
            result = receipts.poll_receipt(
                HREF,
                'Webin-1',
                's3cret',
                on_receipt=on_receipt,
                on_error=on_error,
                on_http_error=on_http_error,
            )
        return result, on_error, on_http_error

    return run


def test_pending_submission_is_polled_again_later(poll):
    result, on_error, on_http_error = poll(202)

    assert result == (False, None)
    on_error.assert_not_called()
    on_http_error.assert_not_called()


def test_finished_receipt_is_parsed_and_handled(poll):
    result, on_error, _ = poll(200)

    assert result == (True, 'true')
    on_error.assert_not_called()


def test_unparsable_receipt_is_reported(poll):
    result, on_error, _ = poll(200, text='not xml')

    assert result == (False, None)
    assert 'Unrecognised response from ENA' in on_error.call_args.args[0]


def test_handler_failure_is_reported(poll):
    def on_receipt(tree):
        raise KeyError('accession')

    result, on_error, _ = poll(200, on_receipt=on_receipt)

    assert result == (False, None)
    assert HREF in on_error.call_args.args[0]


def test_other_http_status_is_reported_to_on_http_error(poll):
    result, on_error, on_http_error = poll(500, text='Server error')

    assert result == (False, None)
    on_error.assert_not_called()
    assert 'HTTP 500' in on_http_error.call_args.args[0]
