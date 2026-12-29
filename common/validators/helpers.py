import datetime
import json
import subprocess
import unicodedata

import requests

import common.schemas.utils.data_utils as d_utils
from common.repositories.ena import taxonomy as ena_taxonomy
from common.utils.logger import logger

# HTML error message templates for taxonomy validation failures.
# Used by check_taxon_ena_submittable() to produce user-facing error strings.
MESSAGE = {
    # Shown when a taxon has a scientific name that is not a valid binomial (genus + species).
    'validation_msg_invalid_binomial_name': "For the TAXON_ID,  <strong>%s</strong>, the scientific name, <strong>%s</strong>, is not a valid binomial name. "
    "Please contact <a href='mailto:ena-asg@ebi.ac.uk'>ena-asg@ebi.ac.uk</a> or "
    "<a href='mailto:ena-dtol@ebi.ac.uk'>ena-dtol@ebi.ac.uk</a> or "
    "<a href='mailto:ena-bge@ebi.ac.uk'>ena-bge@ebi.ac.uk</a> to request assistance for this taxonomy.",
    # Shown when ENA marks the taxon as not submittable (e.g. environmental samples, metagenomes).
    'validation_msg_not_submittable_taxon': "TAXON_ID <strong>%s</strong> is not 'submittable' to ENA. Please see "
    "<a href='https://ena-docs.readthedocs.io/en/latest/faq/taxonomy_requests.html#creating-taxon-requests'>here</a> "
    "and contact <a href='mailto:ena-asg@ebi.ac.uk'>ena-asg@ebi.ac.uk</a> or "
    "<a href='mailto:ena-dtol@ebi.ac.uk'>ena-dtol@ebi.ac.uk</a> or "
    "<a href='mailto:ena-bge@ebi.ac.uk'>ena-bge@ebi.ac.uk</a> to request an "
    "informal placeholder species name. Please also refer to the ASG/DTOL/ERGA SOP.",
}


def validate_date(date_text):
    """
    Validate that date_text is a well-formed YYYY-MM-DD date in the past.

    Raises ValueError if the format is wrong, AssertionError if the date is
    today or in the future.
    """
    try:
        datetime.datetime.strptime(date_text, '%Y-%m-%d')
    except ValueError:
        raise ValueError("Incorrect data format, should be YYYY-MM-DD")
    todayis = datetime.date.today()
    enteredtime = datetime.datetime.strptime(date_text, '%Y-%m-%d').date()
    try:
        assert todayis > enteredtime
    except AssertionError:
        raise AssertionError("Incorrect date entered: date is in the future")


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
        errors.append(MESSAGE['validation_msg_not_submittable_taxon'] % (taxon))
        return errors, taxinfo

    try:
        body = ena_taxonomy.fetch_taxon(taxon, by=by)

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

        is_taxon_binomial = d_utils.convert_string_to_boolean(taxinfo["binomial"])
        if is_binomial_required and not is_taxon_binomial:
            errors.append(
                MESSAGE['validation_msg_invalid_binomial_name']
                % (taxon, taxinfo["scientificName"])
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
            errors.append(MESSAGE['validation_msg_not_submittable_taxon'] % (taxon))

    return errors, taxinfo


def clean_str(s):
    # Normalise Unicode spaces (e.g. NBSP → normal space)
    normalised = unicodedata.normalize('NFKC', str(s))
    # Remove all leading/trailing whitespace (including NBSP, zero-width)
    return normalised.strip()
