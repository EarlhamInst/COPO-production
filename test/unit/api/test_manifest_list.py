"""
The API manifest list (`populate_manifest_table`) lists each manifest
group in a fixed order, and lists every schema in
`settings.COPO_SCHEMA_URL` unless the schema opts out with `'in_api': False`.

To execute these tests, run: $ pytest test/unit/api/test_manifest_list.py
"""

import json
from types import SimpleNamespace
from unittest import mock

from django.test import RequestFactory, override_settings

from src.apps.api.views import manifest_view

SAMPLE_CHECKLISTS = [
    {'primary_id': 'ERC000011', 'name': 'ENA default'},
    {'primary_id': 'COPO_B', 'name': 'COPO b'},
    {'primary_id': 'COPO_A', 'name': 'COPO a'},
    {'primary_id': 'ERC000001', 'name': 'ENA first'},
]
BARCODE_CHECKLISTS = [{'primary_id': 'ERC000050', 'name': 'Barcode '}]
READ_CHECKLISTS = [
    {'primary_id': 'read', 'name': 'read Checklist'},
    {'primary_id': 'other', 'name': 'not listed'},
]
PROFILE_TYPES = [
    SimpleNamespace(type='erga', is_dtol_profile=True, description='ERGA'),
    SimpleNamespace(type='dtolenv', is_dtol_profile=True, description='env'),
    SimpleNamespace(type='genomics', is_dtol_profile=False, description='x'),
]

BUILT_IN_SCHEMAS = {
    'COPO_SINGLE_CELL': {'url': 'a', 'api_manifest_type': 'single_cell'},
    'COPO_IMAGE_REMBI': {'url': 'b', 'api_manifest_type': 'rembi_images'},
    'COPO_IMAGE_STX_FISH': {'url': 'c', 'api_manifest_type': 'stx_fish_images'},
    'COPO_READ': {'url': 'd', 'api_manifest_type': 'copo_read'},
}

EXPECTED_TYPE_ORDER = [
    'copo_samples',
    'ena_samples',
    'ena_barcode',
    'copo_read',
    'ena_read',
    'tol_samples',
    'rembi_images',
    'stx_fish_images',
    'single_cell',
]


def _checklists(schema_name, checklist_id=''):
    return {
        f'{schema_name}_2': {'name': f'{schema_name} z', 'standard': 's'},
        f'{schema_name}_1': {'name': f'{schema_name} a', 'standard': 's'},
    }


def _manifest_list(schemas):
    checklist_service = mock.Mock()
    checklist_service.get_general_sample_checklists_no_fields.return_value = (
        SAMPLE_CHECKLISTS
    )
    checklist_service.get_barcoding_checklists_no_fields.return_value = (
        BARCODE_CHECKLISTS
    )
    checklist_service.get_sample_checklists_no_fields.return_value = (
        READ_CHECKLISTS
    )
    schema_service = mock.Mock()
    schema_service.get_checklists.side_effect = _checklists
    profile_service = mock.Mock()
    profile_service.get_profile_types.return_value = PROFILE_TYPES

    with override_settings(COPO_SCHEMA_URL=schemas), mock.patch.multiple(
        manifest_view,
        EnaChecklist=mock.Mock(return_value=checklist_service),
        Schemas=mock.Mock(return_value=schema_service),
        ProfileType=mock.Mock(return_value=profile_service),
        get_blank_manifest_url=lambda *args: '/' + '/'.join(args) + '.xlsx',
        get_blank_tol_manifest_url=lambda *args: '/' + '/'.join(args) + '.xlsx',
        get_sop_url=lambda *args: '/sop',
    ):
        response = manifest_view.populate_manifest_table(
            RequestFactory().get('/')
        )
    return json.loads(response.content)


def _type_order(manifests):
    order = []
    for item in manifests:
        if item['type'] not in order:
            order.append(item['type'])
    return order


def test_the_manifest_groups_keep_their_order():
    manifests = _manifest_list(BUILT_IN_SCHEMAS)

    assert _type_order(manifests) == EXPECTED_TYPE_ORDER
    assert [m['manifest_id'] for m in manifests[:4]] == [
        'COPO_A',
        'COPO_B',
        'ERC000001',
        'ERC000011',
    ]
    assert [m['label'] for m in manifests if m['type'] == 'copo_read'] == [
        'COPO_READ a',
        'COPO_READ z',
    ]
    assert [m['name'] for m in manifests if m['type'] == 'tol_samples'] == ['ERGA']


def test_a_new_schema_is_listed_after_the_known_groups():
    schemas = {
        'COPO_ZEBRA': {'url': 'z'},
        **BUILT_IN_SCHEMAS,
        'COPO_APPLE': {'url': 'y', 'api_manifest_type': 'apples'},
    }

    manifests = _manifest_list(schemas)

    assert _type_order(manifests) == EXPECTED_TYPE_ORDER + ['apples', 'copo_zebra']
    zebra = [m for m in manifests if m['type'] == 'copo_zebra']
    assert zebra[0]['blank_manifest_url'] == '/COPO_ZEBRA/COPO_ZEBRA_1.xlsx'


def test_a_schema_can_stay_out_of_the_api():
    schemas = {**BUILT_IN_SCHEMAS, 'PRIVATE': {'url': 'p', 'in_api': False}}

    assert _type_order(_manifest_list(schemas)) == EXPECTED_TYPE_ORDER


def test_the_settings_give_each_built_in_schema_its_api_type():
    from django.conf import settings

    for name, schema in BUILT_IN_SCHEMAS.items():
        assert settings.COPO_SCHEMA_URL[name].get('api_manifest_type') == (
            schema['api_manifest_type']
        )
