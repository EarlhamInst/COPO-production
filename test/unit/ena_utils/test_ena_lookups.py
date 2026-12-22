'''Unit tests for the small ENA lookups in common/repositories/ena/:
the release XML, the reporting API, taxonomy, the portal search, the
BioSamples text search and the checklist download.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_lookups.py
'''

from unittest import mock

import pytest
import requests
from lxml import etree

from common.repositories.ena import (
    checklists,
    portal,
    reports,
    samples,
    taxonomy,
)
from common.repositories.ena.submission import build_release_xml


def response(status_code=200, json_data=None, text=''):
    resp = mock.Mock(status_code=status_code, text=text)
    resp.json.return_value = json_data
    resp.content = text.encode()
    return resp


# --- Release XML ---


def test_release_xml_releases_the_accession():
    root = build_release_xml('PRJEB12345')

    releases = root.findall('./ACTIONS/ACTION/RELEASE')
    assert [r.get('target') for r in releases] == ['PRJEB12345']
    assert b'<RELEASE target="PRJEB12345"/>' in etree.tostring(root)


def test_release_xml_is_a_new_document_each_time():
    build_release_xml('PRJEB1')

    assert len(build_release_xml('PRJEB2').findall('./ACTIONS/ACTION/RELEASE')) == 1


# --- Reporting API ---


@pytest.fixture
def report_get():
    with mock.patch.object(reports.ena_requests, 'get') as get, mock.patch.object(
        reports, 'logger'
    ), mock.patch.object(
        reports, 'get_env', return_value='https://ena.example.org/report/'
    ):
        yield get


def file_report(name, analysis_id='ERZ1', analysis_type='SEQUENCE_ANNOTATION'):
    return {
        'report': {
            'fileName': name,
            'archiveStatus': 'ARCHIVED',
            'releaseStatus': 'PRIVATE',
            'id': analysis_id,
            'analysisType': analysis_type,
        }
    }


def test_run_files_status_lists_each_file(report_get):
    report_get.return_value = response(
        json_data=[file_report('r1.fq.gz'), {'no_report': 1}, file_report('r2.fq.gz')]
    )

    status = reports.get_run_files_status('ERR1', 'Webin-1', 'pw')

    assert status == 'r1.fq.gz : ARCHIVED : PRIVATE<br/>r2.fq.gz : ARCHIVED : PRIVATE'
    url, user, password = report_get.call_args.args
    assert url == 'https://ena.example.org/report/run-files/ERR1?format=json'
    assert (user, password) == ('Webin-1', 'pw')


def test_run_files_status_uses_copos_login_by_default(report_get):
    report_get.return_value = response(json_data=[])
    with mock.patch.object(
        reports, '_default_credentials', return_value=('Webin-COPO', 'copo-pw')
    ):
        assert reports.get_run_files_status('ERR1') == ''

    assert report_get.call_args.args[1:] == ('Webin-COPO', 'copo-pw')


def test_run_files_status_reports_an_ena_error(report_get):
    report_get.return_value = response(status_code=500, text='down')

    assert (
        reports.get_run_files_status('ERR1', 'u', 'p')
        == reports.FILE_STATUS_UNAVAILABLE
    )


def test_run_files_status_is_empty_when_ena_cannot_be_reached(report_get):
    report_get.side_effect = requests.ConnectionError('refused')

    assert reports.get_run_files_status('ERR1', 'u', 'p') == ''


def test_analysis_files_status_groups_files_by_analysis(report_get):
    report_get.return_value = response(
        json_data=[
            file_report('a.gff3.gz', 'ERZ1'),
            file_report('b.gff3.gz', 'ERZ1'),
            file_report('c.gff3.gz', 'ERZ2'),
            file_report('d.fa.gz', 'ERZ3', analysis_type='SEQUENCE_ASSEMBLY'),
        ]
    )

    status = reports.get_analysis_files_status_by_project(
        'PRJEB1', 'SEQUENCE_ANNOTATION', 'u', 'p'
    )

    assert status == {
        'ERZ1': 'a.gff3.gz : ARCHIVED : PRIVATE<br/>b.gff3.gz : ARCHIVED : PRIVATE',
        'ERZ2': 'c.gff3.gz : ARCHIVED : PRIVATE',
    }


@pytest.mark.parametrize(
    'outcome',
    [response(status_code=503), requests.ConnectionError('refused')],
    ids=['ena_error', 'unreachable'],
)
def test_analysis_files_status_is_empty_on_failure(report_get, outcome):
    if isinstance(outcome, Exception):
        report_get.side_effect = outcome
    else:
        report_get.return_value = outcome

    assert reports.get_analysis_files_status_by_project('PRJEB1', 'X', 'u', 'p') == {}


def test_study_status_returns_enas_report(report_get):
    report_get.return_value = response(
        json_data=[{'report': {'releaseStatus': 'PUBLIC'}}]
    )

    assert reports.get_study_status('u', 'p', 'PRJEB1') == [
        {'report': {'releaseStatus': 'PUBLIC'}}
    ]
    assert report_get.call_args.args[0].endswith('projects/PRJEB1')


@pytest.mark.parametrize(
    'outcome',
    [response(status_code=404, text='not found'), requests.Timeout('slow')],
    ids=['ena_error', 'unreachable'],
)
def test_study_status_is_empty_on_failure(report_get, outcome):
    if isinstance(outcome, Exception):
        report_get.side_effect = outcome
    else:
        report_get.return_value = outcome

    assert reports.get_study_status('u', 'p', 'PRJEB1') == []


# --- Taxonomy ---


def test_taxon_lookup_by_id_and_name_quotes_the_value():
    with mock.patch.object(
        taxonomy.requests, 'get', return_value=response(text='[]')
    ) as get:
        taxonomy.fetch_taxon('9606')
        taxonomy.fetch_taxon('Homo sapiens; rm -rf /', by='binomial')

    id_url, name_url = (c.args[0] for c in get.call_args_list)
    assert id_url.endswith('/ena/taxonomy/rest/tax-id/9606')
    # The name is URL-encoded, never passed to a shell
    assert name_url.endswith('/scientific-name/Homo%20sapiens%3B%20rm%20-rf%20%2F')
    assert all(c.kwargs['timeout'] for c in get.call_args_list)


def test_unknown_taxon_lookup_is_refused():
    with pytest.raises(ValueError):
        taxonomy.fetch_taxon('9606', by='common_name')


def test_empty_taxon_response_is_returned_as_an_empty_string():
    with mock.patch.object(taxonomy.requests, 'get', return_value=response(text='')):
        assert taxonomy.fetch_taxon('0') == ''


def test_taxa_by_scientific_name():
    taxa = [{'taxId': '9606', 'scientificName': 'Homo sapiens'}]
    with mock.patch.object(
        taxonomy.requests, 'get', return_value=response(json_data=taxa)
    ):
        assert taxonomy.get_taxa_by_scientific_name('Homo sapiens') == taxa

    with mock.patch.object(
        taxonomy.requests, 'get', return_value=response(status_code=404)
    ):
        assert taxonomy.get_taxa_by_scientific_name('Nonexistent') == []


# --- Portal search ---


def test_portal_search_posts_the_form():
    records = [{'accession': 'SAMEA123456789'}]
    with mock.patch.object(
        portal.requests, 'post', return_value=response(json_data=records)
    ) as post, mock.patch.object(
        portal, 'get_env', return_value='https://ena.example.org/search'
    ):
        assert (
            portal.search('sample', 'secondary_sample_accession=ERS1', 'accession')
            == records
        )

    assert post.call_args.args == ('https://ena.example.org/search',)
    assert post.call_args.kwargs['data'] == {
        'result': 'sample',
        'query': 'secondary_sample_accession=ERS1',
        'fields': 'accession',
        'format': 'json',
    }
    assert post.call_args.kwargs['timeout']


def test_portal_search_raises_on_an_http_error():
    error_response = response(status_code=500)
    error_response.raise_for_status.side_effect = requests.HTTPError('500')
    with mock.patch.object(
        portal.requests, 'post', return_value=error_response
    ), mock.patch.object(
        portal, 'get_env', return_value='https://ena.example.org/search'
    ):
        with pytest.raises(requests.HTTPError):
            portal.search('sample', 'q', 'accession')


# --- BioSamples text search ---


def test_biosamples_search_returns_the_first_sample_without_links():
    found = (
        '{"_embedded": {"samples": [{"accession": "SAMEA1", "name": "s1", '
        '"characteristics": {}, "_links": {}}]}}'
    )
    with mock.patch.object(
        samples.requests, 'get', return_value=response(text=found)
    ) as get:
        assert samples.query_bio_samples('ERS1') == {
            'accession': 'SAMEA1',
            'name': 's1',
            'characteristics': {},
        }

    assert 'findByText?text=ERS1' in get.call_args.args[0]
    assert get.call_args.kwargs['timeout']


# --- Checklist download ---


def test_checklist_is_downloaded_with_the_webin_login():
    with mock.patch.object(
        checklists.ena_requests,
        'get',
        return_value=response(text='<CHECKLIST_SET/>'),
    ) as get:
        text = checklists.load_checklist(
            'https://ena.example.org/checklists',
            'Webin-1',
            'pw',
            {'Accept': 'application/xml'},
        )

    assert text == '<CHECKLIST_SET/>'
    assert get.call_args.args == ('https://ena.example.org/checklists', 'Webin-1', 'pw')
    assert get.call_args.kwargs['headers'] == {'Accept': 'application/xml'}


def test_checklist_download_failure_returns_an_empty_string():
    with mock.patch.object(
        checklists.ena_requests,
        'get',
        side_effect=requests.ConnectionError('refused'),
    ), mock.patch.object(checklists, 'logger'):
        assert checklists.load_checklist('url', 'u', 'p', {}) == ''


def test_both_checklist_handlers_use_the_shared_download():
    with mock.patch.object(
        checklists, 'load_checklist', return_value='x'
    ) as load, mock.patch.object(checklists, 'get_env', return_value='Webin-1@x'):
        checklists.EnaChecklistHandler()._load_checklist('url1')
        checklists.EnaReadChecklistHandler()._load_checklist('url2')

    assert [c.args[0] for c in load.call_args_list] == ['url1', 'url2']
