# Tests for the URL prefix shared by each schema's pages and endpoints
#
# To execute these tests, run: $ pytest test/unit/schema_submission/test_schema_url_prefix.py

import pytest
from django.conf import settings
from django.test import Client, override_settings
from django.urls import Resolver404, resolve, reverse

JS_PATH = 'src/apps/copo_schema_submission/static/copo/js/copo_schema.js'
TEMPLATE_PATH = 'src/apps/copo_schema_submission/templates/copo/copo_schema.html'
VIEWS_PATH = 'src/apps/copo_schema_submission/views.py'


def _read(path):
    with open(path, encoding='utf-8') as f:
        return f.read()


def test_prefix_settings():
    assert settings.SCHEMA_SUBMISSION_URL_PREFIX == 'copo/schemas/'
    assert not hasattr(settings, 'SCHEMA_SUBMISSION_LEGACY_URL_PREFIX')


def test_reverse_uses_the_new_prefix():
    url = reverse(
        'copo_schema_submission:copo_schema',
        kwargs={
            'profile_id': 'abc123',
            'schema_name': 'COPO_READ',
            'ui_component': 'reads',
        },
    )
    assert url == '/copo/schemas/view/abc123/COPO_READ/reads'

    term_url = reverse(
        'copo_schema_submission:display_term',
        args=['COPO_SINGLE_CELL', 'sex'],
    )
    assert term_url == '/copo/schemas/term/COPO_SINGLE_CELL/sex'


def test_the_new_prefix_resolves_to_the_schema_views():
    match = resolve('/copo/schemas/save_schema_records/abc123/COPO_SINGLE_CELL/')
    assert match.url_name == 'save_schema_records'
    assert match.kwargs == {
        'profile_id': 'abc123',
        'schema_name': 'COPO_SINGLE_CELL',
    }


def test_the_old_prefix_no_longer_serves_the_schema_pages():
    with pytest.raises(Resolver404):
        resolve('/copo/copo_single_cell/save_schema_records/abc123/COPO_SINGLE_CELL/')


@pytest.mark.parametrize(
    ('schema_name', 'term'),
    [
        ('COPO_SINGLE_CELL', 'sex'),
        ('COPO_READ', 'library_strategy'),
        ('COPO_IMAGE_REMBI', 'rembi_annotations'),
    ],
)
@override_settings(ALLOWED_HOSTS=['testserver'])
def test_an_old_term_uri_permanently_redirects_to_the_new_prefix(schema_name, term):
    response = Client().get(f'/copo/copo_single_cell/term/{schema_name}/{term}')

    assert response.status_code == 301
    assert response['Location'] == f'/copo/schemas/term/{schema_name}/{term}'


def test_page_passes_the_prefix_to_the_javascript():
    assert '"schema_url_prefix": f"/{settings.SCHEMA_SUBMISSION_URL_PREFIX}"' in (
        _read(VIEWS_PATH)
    )
    assert (
        '<input type="hidden" id="schema_url_prefix" value="{{ schema_url_prefix }}" />'
        in _read(TEMPLATE_PATH)
    )


def test_javascript_does_not_hard_code_the_prefix():
    js = _read(JS_PATH)
    assert '/copo/copo_single_cell/' not in js
    for endpoint in (
        'download_manifest/',
        'parse_schema_spreadsheet/',
        'save_schema_records/',
    ):
        assert f"$('#schema_url_prefix').val() +\n" in js
        assert f"'{endpoint}' +" in js
