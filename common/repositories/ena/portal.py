# ENA Portal API search (public, no Webin login)
import requests

from common.repositories.ena.webin_requests import ENA_REQUEST_TIMEOUT
from common.utils.helpers import get_env


def search(result, query, fields, timeout=ENA_REQUEST_TIMEOUT):
    # POST a form-encoded search, e.g. result='sample',
    # query='secondary_sample_accession=ERS0000001', fields='accession'.
    # Returns the list of matching records.
    response = requests.post(
        get_env('ENA_PORTAL_SEARCH_URL'),
        data={'result': result, 'query': query, 'fields': fields, 'format': 'json'},
        timeout=timeout,
    )
    response.raise_for_status()
    return response.json()
