'''Unit tests for manifest dropdown menus whose options come from the profile.

A schema's handler can override `get_profile_dropdown_options()` to offer
options that the schema cannot list e.g. the names of the profile's samples.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_profile_dropdown_options.py
'''

from io import BytesIO

import openpyxl
import pytest

from common.schemas.schema_handlers.base import SchemaHandler

SCHEMA = {
    'name': 'ANY_SCHEMA',
    'checklists': {'chk': {}},
    'enums': {},
    'schemas': {
        'study': [
            {
                'term_name': name,
                'term_label': label,
                'term_description': label,
                'term_example': 'example',
                'term_type': 'string',
                'identifier': name == 'study_id',
                'identifier_prefix': '',
                'referenced_component': '',
                'chk': 'M',
            }
            for name, label in [('study_id', 'Study ID'), ('unit', 'Unit')]
        ]
    },
}


def write_manifest(handler, **kwargs):
    manifest = BytesIO()
    handler.write_manifest(SCHEMA, checklist_id='chk', file_path=manifest, **kwargs)
    return openpyxl.load_workbook(manifest)


def get_dropdowns(workbook):
    return {
        str(rule.sqref).split(':')[0]: rule.formula1
        for rule in workbook['study'].data_validations.dataValidation
    }


class HandlerWithOptions(SchemaHandler):
    def __init__(self, options):
        self.options = options
        self.profile_ids = set()

    def get_profile_dropdown_options(self, component_name, term_name, profile_id):
        self.profile_ids.add(profile_id)
        return self.options if term_name == 'unit' else []


def test_no_field_has_profile_options_by_default():
    assert get_dropdowns(write_manifest(SchemaHandler(), profile_id='p1')) == {}


def test_options_are_offered_only_for_their_field():
    workbook = write_manifest(HandlerWithOptions(['U1', 'U2']), profile_id='p1')
    assert get_dropdowns(workbook) == {'B5': '"U1,U2"'}


def test_options_too_long_for_a_cell_rule_are_listed_on_the_hidden_sheet():
    # Excel only allows 255 characters of options in a dropdown menu
    options = [f'observation_unit_{number}' for number in range(40)]
    workbook = write_manifest(HandlerWithOptions(options), profile_id='p1')

    assert get_dropdowns(workbook)['B5'].startswith('data_values!')
    listed = [cell.value for cell in workbook['data_values']['A']]
    assert listed == ['Unit', *options]


@pytest.mark.parametrize(
    'kwargs, profile_id',
    [
        ({}, None),
        ({'profile_id': 'p1'}, 'p1'),
        ({'schema_record': {'profile_id': 'p2', 'components': {}}}, 'p2'),
    ],
)
def test_the_profile_is_the_one_that_the_manifest_is_for(kwargs, profile_id):
    handler = HandlerWithOptions([])
    write_manifest(handler, **kwargs)
    assert handler.profile_ids == {profile_id}
