# EBI's Ontology Lookup Service (OLS)
from urllib.parse import quote

import requests

from common.utils.logger import logger

# Seconds to wait for EBI's Ontology Lookup Service (OLS) before giving up
OLS_TIMEOUT = 30


class OntologyLookupUnavailable(Exception):
    '''Raised when EBI's Ontology Lookup Service (OLS) can't be reached or
    fails, so a term can't be checked either way. Callers report this
    instead of an invalid value, since the term may well be valid.'''


def _get_from_ols(url):
    try:
        response = requests.get(url, timeout=OLS_TIMEOUT)
    except requests.RequestException as error:
        logger.error(f'OLS could not be reached: {error}')
        raise OntologyLookupUnavailable(str(error)) from error
    # A server error or rate limit says nothing about the term itself
    if response.status_code >= 500 or response.status_code == 429:
        logger.error(f'OLS returned HTTP {response.status_code} for {url}')
        raise OntologyLookupUnavailable(f'OLS returned HTTP {response.status_code}')
    return response


def check_ontology_term(ontology_id, ancestor, term):
    """
    Check that `term` exists in the given ontology and descends from `ancestor`.

    Queries the EBI OLS4 API for an exact label/synonym match, then verifies
    that the matched entity has `ancestor` in its hierarchical ancestor list.

    Args:
        ontology_id: OLS ontology ID, e.g. "efo" or "uberon".
        ancestor:    Numeric part of the ancestor term ID, e.g. "0000001".
        term:        The label or synonym string to look up.

    Returns:
        True if a matching term that descends from ancestor is found, else False.

    Raises:
        OntologyLookupUnavailable: if OLS can't be reached or fails.
    """
    encoded_term = quote(
        term
    )  # URL-encode the term to handle spaces and special characters
    ontology_id_lower = (
        ontology_id.lower()
    )  # OLS4 API seems to require lowercase ontology IDs
    url = f"https://www.ebi.ac.uk/ols4/api/v2/entities?search={encoded_term}&size=10&page=0&facetFields=ontologyId+type&lang=en&exactMatch=true&ontologyId={ontology_id_lower}"
    response = _get_from_ols(url)

    if response.status_code == 200:
        data = response.json()
        for elm in data.get("elements", []):
            # Accept a match on label or any synonym (handles both plain strings and
            # dicts with a "value" key, as OLS4 returns synonyms in both formats).
            if term in elm.get("label", []) or any(
                (
                    (synonym == term)
                    if isinstance(synonym, str)
                    else (synonym.get("value") == term)
                )
                for synonym in elm.get("synonym", [])
            ):
                for ancestor_uri in elm.get("hierarchicalAncestor", []):
                    # Ancestor URIs end with "{ontology_id}_{ancestor}" (case variants exist).
                    if ancestor_uri.endswith(
                        f"{ontology_id}_{ancestor}"
                    ) or ancestor_uri.endswith(f"{ontology_id.upper()}_{ancestor}"):
                        return True
    return False


def check_ncbi_taxon_term(term):
    """
    Verify that an NCBI Taxon ID exists and is not obsolete via EBI OLS4.

    Args:
        term: Numeric NCBI taxon ID as a string, e.g. "9606".

    Returns:
        True if the taxon is found and its CURIE matches "NCBITaxon:{term}",
        False otherwise.

    Raises:
        OntologyLookupUnavailable: if OLS can't be reached or fails.
    """
    url = f"https://www.ebi.ac.uk/ols4/api/v2/ontologies/ncbitaxon/classes/http%253A%252F%252Fpurl.obolibrary.org%252Fobo%252FNCBITaxon_{term}?includeObsoleteEntities=false"
    response = _get_from_ols(url)
    if response.status_code == 200:
        data = response.json()
        curie = data.get("curie", "")
        if curie == f"NCBITaxon:{term}":
            return True
    return False
