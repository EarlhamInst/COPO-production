import json
from urllib.parse import urljoin

import requests

from common.schema_versions.lookup.dtol_lookups import API_KEY
from common.utils import helpers
from common.utils.logger import Logger


def make_tax_from_sample(s):
    out = dict()
    out["SYMBIONT"] = "symbiont"
    out["TAXON_ID"] = s["TAXON_ID"]
    out["ORDER_OR_GROUP"] = s["ORDER_OR_GROUP"]
    out["FAMILY"] = s["FAMILY"]
    out["GENUS"] = s["GENUS"]
    out["SCIENTIFIC_NAME"] = s["SCIENTIFIC_NAME"]
    out["INFRASPECIFIC_EPITHET"] = s["INFRASPECIFIC_EPITHET"]
    out["CULTURE_OR_STRAIN_ID"] = s["CULTURE_OR_STRAIN_ID"]
    out["COMMON_NAME"] = s["COMMON_NAME"]
    out["TAXON_REMARKS"] = s["TAXON_REMARKS"]
    out["RACK_OR_PLATE_ID"] = s["RACK_OR_PLATE_ID"]
    out["TUBE_OR_WELL_ID"] = s["TUBE_OR_WELL_ID"]
    for el in out:
        out[el] = str(out[el]).strip()
    return out


public_name_service = helpers.get_env('PUBLIC_NAME_SERVICE')
l = Logger()


def query_public_name_service(sample_list):
    if not sample_list:
        return {}

    headers = {"token": API_KEY}
    url = urljoin(public_name_service, 'request/create')  # public-name
    # url = "https://id.tol.sanger.ac.uk/api/v3/request/create"
    l.debug("name service urls: " + url)
    try:
        r = requests.post(url=url, json=sample_list, headers=headers)
        if r.status_code == 200:
            resp = json.loads(r.content).get("data", [])
            l.debug(resp)
        else:
            # in the case there is a network issue, just return an empty dict
            resp = []
            l.error(
                'Name service response status code: '
                + str(r.status_code)
                + ' '
                + r.text
            )
        l.log("name service response: " + str(resp))
        return resp
    except Exception as e:
        l.log("PUBLIC NAME SERVER ERROR: " + str(e))
        l.exception(e)
        return []
