# Look up registered samples (BioSamples) at ENA and BioSamples
import json
import time
import xml.etree.ElementTree as ET
from collections import namedtuple

import requests
from django.conf import settings

from common.repositories.ena import webin_requests as ena_requests
from common.repositories.ena.webin_requests import ENA_REQUEST_TIMEOUT
from common.utils.helpers import get_env
from common.utils.logger import logger

RegisteredSample = namedtuple(
    'RegisteredSample', ['accession', 'taxon_id', 'scientific_name']
)


def parse_sample_xml(text):
    # Read the SAMPLE accession, TAXON_ID and SCIENTIFIC_NAME from a SAMPLE_SET XML
    root = ET.fromstring(text)
    sample = root if root.tag == 'SAMPLE' else root.find('.//SAMPLE')
    return RegisteredSample(
        accession=sample.get('accession') if sample is not None else None,
        taxon_id=root.findtext('.//SAMPLE_NAME/TAXON_ID'),
        scientific_name=root.findtext('.//SAMPLE_NAME/SCIENTIFIC_NAME'),
    )


def _sample_or_none(response):
    if response.status_code != requests.codes.ok:
        return None
    return parse_sample_xml(response.text)


def get_webin_sample(accession, user=None, password=None):
    # The sample as registered with Webin (ENA_V1_SAMPLE_SERVICE); needs a Webin login.
    # Defaults to COPO's Webin account.
    if user is None:
        user = get_env('WEBIN_USER').split('@')[0]
        password = get_env('WEBIN_USER_PASSWORD')
    url = f"{get_env('ENA_V1_SAMPLE_SERVICE')}/{accession}"
    return _sample_or_none(ena_requests.get(url, user, password))


def get_public_sample(accession, timeout=ENA_REQUEST_TIMEOUT):
    # The public sample record from the ENA Browser API (ENA_BROWSER_SERVICE)
    url = f"{get_env('ENA_BROWSER_SERVICE')}/xml/{accession}"
    return _sample_or_none(requests.get(url, timeout=timeout))


ENA_BROWSER_XML_PAYLOAD = {
    'expanded': True,
    'annotationOnly': False,
    'lineLimit': 0,
    'download': False,
    'gzip': True,
    'set': True,
    'includeLinks': False,
    'range': 'string',
    'complement': True,
}


def fetch_public_records_xml(accessions, retries=3, timeout=30):
    """POST to the ENA Browser API (settings.ENA_BROWSER_API_URL['xml']) for the XML
    of many records at once, e.g. samples by BioSample accession. Returns the response.

    Read timeouts and connection errors are retried with backoff (1s, 2s, ...); the
    last one is raised if every attempt fails.
    """
    payload = {'accessions': list(accessions), **ENA_BROWSER_XML_PAYLOAD}
    last_exception = None
    for attempt in range(retries):
        try:
            return requests.post(
                settings.ENA_BROWSER_API_URL['xml'],
                headers={
                    'accept': 'application/xml',
                    'Content-Type': 'application/json',
                },
                json=payload,
                timeout=timeout,
            )
        except (
            requests.exceptions.ReadTimeout,
            requests.exceptions.ConnectionError,
        ) as e:
            last_exception = e
            if attempt < retries - 1:
                time.sleep(2**attempt)
        except Exception as e:
            logger.exception(
                f"Unexpected error occurred while making a POST request to ENA's API: {e}"
            )
            raise

    logger.error(f'ENA API request failed after {retries} attempts: {last_exception}')
    raise last_exception


def query_bio_samples(acc):
    sample = dict()
    # get an additional information accessible through Biosamples
    resp = requests.get(
        f'https://{settings.ENA_URL_HOSTNAME}/biosamples/api/samples/search/findByText?text='
        + acc
        + '%20AND%20external_references_name_crt=ENA',
        timeout=ENA_REQUEST_TIMEOUT,
    )
    samples = json.loads(resp.content.decode('utf-8'))
    sub = samples['_embedded']['samples'][0]
    sub_chars = sub['characteristics']
    for x in sub:
        if not x.startswith('_'):
            sample[x] = sub[x]
    return sample
