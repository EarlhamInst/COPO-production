# ENA Portal, browser API search (public, no Webin login)
from xml.etree.ElementTree import fromstring

import requests
from django.conf import settings
from xmljson import badgerfish as bf

from common.repositories.ena.webin_requests import ENA_REQUEST_TIMEOUT
from common.utils.helpers import get_env

from .samples import query_bio_samples
from .utils import iterate_over_attributes


def _get_browser_view_xml(acc):
    # An ENA record (such as a submission, study, sample etc)
    # as an XML from the ENA Browser
    resp = requests.get(
        f'http://{settings.ENA_URL_HOSTNAME}/ena/browser/view/'
        + acc
        + '%26display%3Dxml',
        timeout=ENA_REQUEST_TIMEOUT,
    )
    return fromstring(resp.content.decode('utf-8'))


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


def query_ena(acc):
    # query ENA for primary accession
    # print('querying ena for: ' + acc)
    return bf.data(_get_browser_view_xml(acc))


def do_import_ena_accession(acc):
    # iteritively convert to correct json format
    data = query_ena(acc)

    # start dict
    out = dict()
    out['GENERAL'] = iterate_over_attributes(data, 'SUBMISSION')
    for sub in data['ROOT']['SUBMISSION']['SUBMISSION_LINKS']['SUBMISSION_LINK']:
        el_type = sub['XREF_LINK']['DB']['$']
        sub_dict = do_sub_element(el_list=sub['XREF_LINK']['ID']['$'], el_type=el_type)

        # do further call to Biosamples if we are dealing with samples
        if el_type == 'ENA-SAMPLE':
            for s in sub_dict:
                acc = s['accession']
                v = query_bio_samples(acc)
                sub_dict[0].update(v)
            out[el_type] = sub_dict

        elif sub_dict:
            out[el_type] = sub_dict

    # print(data)
    return out


def do_sub_element(el_list, el_type):
    # call to ENA for additional elements

    # array of elements to extract
    do_if = ['SUBMISSION', 'STUDY', 'SAMPLE', 'EXPERIMENT']

    out = dict()
    out_list = list()

    if '-' in el_type:
        short_form_type = el_type[el_type.index('-') + 1 :]

    if short_form_type in do_if:
        # init output dict
        if type(el_list) == str:
            el_list = [el_list]

        for el in el_list:
            # do lookup
            data = bf.data(_get_browser_view_xml(el))
            x = iterate_over_attributes(data, short_form_type)
            out_list.append(x)

    return out_list
