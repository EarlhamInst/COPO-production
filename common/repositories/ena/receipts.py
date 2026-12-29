# Asynchronous submissions to ENA's v2 submit API (ENA_V2_SERVICE_ASYNC)
import json
import xml.etree.ElementTree as ET
from collections import namedtuple

from common.repositories.ena import webin_requests as ena_requests
from common.utils.logger import logger

AsyncReceipt = namedtuple('AsyncReceipt', ['submission_id', 'poll_href'])

HTTP_PENDING = 202  # ENA is still processing the submission
HTTP_DONE = 200  # The response body is the final XML receipt


def parse_async_receipt(receipt):
    '''Return the submission ID and poll URL from ENA's JSON async receipt.'''
    result = json.loads(receipt)
    return AsyncReceipt(result['submissionId'], result['_links']['poll']['href'])


def poll(href, user, password, accept=None):
    '''Poll an async submission; see HTTP_PENDING and HTTP_DONE.'''
    headers = {'Accept': accept} if accept else None
    return ena_requests.get(href, user, password, headers=headers)


def poll_receipt(
    href, user, password, on_receipt, on_error, on_http_error=None, accept=None
):
    # Poll an async ENA submission once, and hand a finished receipt to `on_receipt`
    response = poll(href, user, password, accept=accept)
    if response.status_code == HTTP_PENDING:
        return False, None

    if response.status_code != HTTP_DONE:
        message = (
            f'ENA returned HTTP {response.status_code} for submission poll. '
            'Will retry; if it persists, contact admin.'
        )
        logger.error(
            f'ENA poll for {href} returned HTTP '
            f'{response.status_code}: {response.text[:500]!r}'
        )
        if on_http_error:
            on_http_error(message)
        return False, None

    logger.log('ENA RECEIPT ' + response.text)
    try:
        tree = ET.fromstring(response.text)
        return True, on_receipt(tree)
    except ET.ParseError as e:
        logger.log('Unrecognised response from ENA ' + str(e))
        on_error(
            ' Unrecognised response from ENA - '
            + str(response.content)
            + ' Please try again later, if it persists contact admins'
        )
    except Exception as e:
        logger.exception(e)
        on_error('API call error processing the ENA receipt. href is: ' + href)
    return False, None
