import requests
from django.conf import settings

from common.repositories.ena.webin_requests import ENA_REQUEST_TIMEOUT
from common.utils.logger import logger


def check_biocollection(voucher_id, qualifier_type):
    """
    Validate a specimen voucher against the EBI Sample Accessioning Hub (SAH) API.

    Returns True if the voucher_id/qualifier_type combination is registered,
    False otherwise (including on network errors).
    """
    url = f"https://{settings.ENA_URL_HOSTNAME}/ena/sah/api/validate"

    try:
        response = requests.get(
            url,
            params={"value": voucher_id, "qualifier_type": qualifier_type},
            timeout=ENA_REQUEST_TIMEOUT,
        )
        if response.status_code == requests.codes.ok:
            is_success = response.json().get('success')
            if is_success:
                return True
            else:
                logger.debug(f"{voucher_id} for {qualifier_type} not registered")
        else:
            logger.error(str(response.status_code) + ":" + response.text)
    except Exception as e:
        logger.exception(e)
    return False
