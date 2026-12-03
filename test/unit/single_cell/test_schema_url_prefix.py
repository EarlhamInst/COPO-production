# Tests for the URL prefix shared by each schema's pages and endpoints

from django.conf import settings
from django.urls import resolve, reverse

JS_PATH = 'src/apps/copo_single_cell_submission/static/copo/js/copo_single_cell.js'
TEMPLATE_PATH = (
    'src/apps/copo_single_cell_submission/templates/copo/copo_single_cell.html'
)
VIEWS_PATH = 'src/apps/copo_single_cell_submission/views.py'


def _read(path):
    with open(path, encoding='utf-8') as f:
        return f.read()


def test_prefix_settings():
    assert settings.SCHEMA_SUBMISSION_URL_PREFIX == 'copo/schemas/'
    assert settings.SCHEMA_SUBMISSION_LEGACY_URL_PREFIX == 'copo/copo_single_cell/'


def test_reverse_uses_the_new_prefix():
    url = reverse(
        'copo_single_cell_submission:copo_singlecell',
        kwargs={
            'profile_id': 'abc123',
            'schema_name': 'COPO_READ',
            'ui_component': 'reads',
        },
    )
    assert url == '/copo/schemas/view/abc123/COPO_READ/reads'

    term_url = reverse(
        'copo_single_cell_submission:display_term',
        args=['COPO_SINGLE_CELL', 'sex'],
    )
    assert term_url == '/copo/schemas/term/COPO_SINGLE_CELL/sex'


def test_new_and_old_prefixes_resolve_to_the_same_view():
    for path in (
        '/copo/schemas/save_singlecell_records/abc123/COPO_SINGLE_CELL/',
        '/copo/copo_single_cell/save_singlecell_records/abc123/COPO_SINGLE_CELL/',
    ):
        match = resolve(path)
        assert match.url_name == 'save_singlecell_records'
        assert match.kwargs == {
            'profile_id': 'abc123',
            'schema_name': 'COPO_SINGLE_CELL',
        }

    old_term = resolve('/copo/copo_single_cell/term/COPO_SINGLE_CELL/sex')
    assert old_term.url_name == 'display_term'
    assert old_term.namespace == 'copo_single_cell_submission_legacy'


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
        'parse_singlecell_spreadsheet/',
        'save_singlecell_records/',
    ):
        assert f"$('#schema_url_prefix').val() +\n" in js
        assert f"'{endpoint}' +" in js
