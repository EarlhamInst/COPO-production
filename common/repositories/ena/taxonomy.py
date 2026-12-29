# Lookups against ENA's public taxonomy REST API
import json
from urllib.parse import quote

import requests
from django.conf import settings

from common.schemas.utils.data_utils import convert_string_to_boolean
from common.utils.logger import logger

from .validation_messages import MESSAGES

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


def check_taxon_ena_submittable(taxon, is_binomial_required=True, by="id"):
    """
    Query the ENA taxonomy REST API to verify a taxon is valid and submittable.

    Args:
        taxon: Taxon ID (string) or scientific name depending on `by`.
        is_binomial_required: If True, also check that the name is a binomial.
        by: "id" to look up by numeric taxon ID, "binomial" by scientific name.

    Returns:
        (errors, taxinfo) — errors is a list of HTML error strings (empty = valid),
        taxinfo is the raw dict returned by ENA (or None on failure).

    Checks performed:
        - ENA returns a result (taxon exists)
        - taxinfo["submittable"] == "true"
        - taxinfo["rank"] is "species" or "subspecies"
        - If is_binomial_required: taxinfo["binomial"] is True
    """
    errors = []
    body = ""
    taxinfo = None

    if by not in ("id", "binomial"):
        errors.append(
            MESSAGES['validation_msg_not_submittable_taxon'].format(taxon_id=taxon)
        )
        return errors, taxinfo

    try:
        body = fetch_taxon(taxon, by=by)

        if body.strip() == "" or body.strip() == "No results.":
            errors.append("ENA returned no results for " + taxon)
            return errors, taxinfo

        taxinfo = json.loads(body)

        if by == "binomial":
            taxinfo = taxinfo[0]

        if taxinfo["submittable"] != 'true':
            errors.append("TAXON_ID " + taxon + " is not submittable to ENA")

        if taxinfo["rank"] not in ["species", "subspecies"]:
            errors.append(
                "TAXON_ID "
                + taxon
                + " is not a 'species' or 'subspecies' level entity."
            )

        is_taxon_binomial = convert_string_to_boolean(taxinfo["binomial"])
        if is_binomial_required and not is_taxon_binomial:
            errors.append(
                MESSAGES['validation_msg_invalid_binomial_name'].format(
                    taxon_id=taxon, scientific_name=taxinfo["scientificName"]
                )
            )
    except requests.exceptions.Timeout:
        logger.error("ENA taxonomy lookup timed out for %s (by=%s)" % (taxon, by))
        errors.append(
            "ENA taxonomy lookup timed out for "
            + taxon
            + ". The ENA service may be slow or unreachable; please retry."
        )
    except Exception as e:
        logger.exception(e)
        try:
            errors.append(
                "ENA returned - "
                + (
                    taxinfo.get("error", "no error returned")
                    if taxinfo
                    else (body or "no response")
                )
                + " - for TAXON_ID "
                + taxon
            )
        except (NameError, AttributeError):
            errors.append(
                MESSAGES['validation_msg_not_submittable_taxon'].format(taxon_id=taxon)
            )

    return errors, taxinfo
