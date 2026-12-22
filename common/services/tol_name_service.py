# Tree of Life (ToL) public name service which issues ToLIDs
import json
from urllib.parse import urljoin

import requests

from common.schema_versions.lookup.dtol_lookups import API_KEY
from common.utils import helpers
from common.utils.logger import logger

public_name_service = helpers.get_env('PUBLIC_NAME_SERVICE')


def query_public_name_service(sample_list):
    if not sample_list:
        return []

    headers = {"token": API_KEY}
    url = urljoin(public_name_service, 'request/create')  # public-name
    # url = "https://id.tol.sanger.ac.uk/api/v3/request/create"
    logger.debug("name service urls: " + url)
    try:
        r = requests.post(url=url, json=sample_list, headers=headers)
        if r.status_code == 200:
            resp = json.loads(r.content).get("data", [])
            logger.debug(resp)
        else:
            # An empty list is returned in the event there is a network issue.
            resp = []
            logger.error(
                'Name service response status code: '
                + str(r.status_code)
                + ' '
                + r.text
            )
        logger.log("name service response: " + str(resp))
        return resp
    except Exception as e:
        logger.log("PUBLIC NAME SERVER ERROR: " + str(e))
        logger.exception(e)
        return []
