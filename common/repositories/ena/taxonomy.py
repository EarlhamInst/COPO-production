# Lookups against ENA's public taxonomy REST API
from urllib.parse import quote

import requests
from django.conf import settings

TAXONOMY_TIMEOUT = 10  # Seconds


def _taxonomy_url(by, taxon):
    base = f'https://{settings.ENA_URL_HOSTNAME}/ena/taxonomy/rest'
    if by == 'id':
        return f'{base}/tax-id/{quote(str(taxon), safe="")}'
    if by == 'binomial':
        return f'{base}/scientific-name/{quote(str(taxon), safe="")}'
    raise ValueError(f'Unknown taxonomy lookup: {by!r}')


def fetch_taxon(taxon, by='id', timeout=TAXONOMY_TIMEOUT):
    '''Return ENA's raw response body for a taxon, looked up by ID or name.

    `by` is 'id' (an NCBI taxon ID) or 'binomial' (a scientific name). ENA
    answers an unknown taxon with an empty body or "No results.", which is
    returned as is for the caller to interpret.
    '''
    return requests.get(_taxonomy_url(by, taxon), timeout=timeout).text or ''


def get_taxa_by_scientific_name(name, timeout=TAXONOMY_TIMEOUT):
    '''Return the list of taxa ENA has for a scientific name ([] if none).'''
    response = requests.get(_taxonomy_url('binomial', name), timeout=timeout)
    if response.status_code != 200:
        return []
    return response.json()
