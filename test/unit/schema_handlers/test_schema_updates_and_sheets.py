'''Unit tests for updating schemas and reading their worksheets.

`update_all_schemas()` updates each schema in `settings.COPO_SCHEMA_URL`
with the handler registered for it so, a schema with its own handler
(e.g. its `write_manifest`) is not processed by the single-cell handler.

`SchemaHandler.schema_sheets` names the worksheets to read because not
every schema spreadsheet has the same worksheets. A missing optional
worksheet is logged as a warning and read as empty while a missing required one
(like `checklists` and `data`) is logged as an error and stops the load.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_schema_updates_and_sheets.py
'''

import os
from io import BytesIO
from unittest import mock

import pandas as pd
import pytest
from django.test import override_settings

from common.schemas.schema_handlers import base, registry
from common.schemas.schema_handlers.base import SchemaHandler
from common.schemas.schema_handlers.registry import register_schema_classes
from common.schemas.schema_handlers.update import update_all_schemas
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaHandler,
)


def schema_workbook(drop=(), rename=None):
    '''A minimal valid schema spreadsheet, without the worksheets in `drop`.'''
    sheets = {
        'allowed_values': pd.DataFrame({'sex': ['female', 'male']}),
        'components': pd.DataFrame({'key': ['study'], 'name': ['Study']}),
        'standards': pd.DataFrame({'key': ['s1'], 'name': ['Standard']}),
        'technologies': pd.DataFrame({'key': ['t1'], 'name': ['Technology']}),
        'term_mapping': pd.DataFrame({'copo_name': ['study_id'], 'ena': ['study']}),
        'checklists': pd.DataFrame({'key': ['chk'], 'name': ['Checklist']}),
        'data': pd.DataFrame(
            {
                'component_name': ['study'],
                'term_name': ['study_id'],
                'term_label': ['Study ID'],
                'term_type': ['string'],
                'term_regex': [None],
                'identifier': [True],
                'referenced_component': [None],
                'chk': ['M'],
            }
        ),
    }
    for name, new_name in (rename or {}).items():
        sheets[new_name] = sheets.pop(name)
    file = BytesIO()
    with pd.ExcelWriter(file, engine='xlsxwriter') as writer:
        for name, df in sheets.items():
            if name not in drop:
                df.to_excel(writer, sheet_name=name, index=False)
    file.seek(0)
    return pd.ExcelFile(file)


class PlainHandler(SchemaHandler):
    # No schema quality checks, so only worksheet warnings are logged
    check_schema_sheets = None


def logged_warnings(log):
    return [call.args[0] for call in log.call_args_list]


# Worksheets


def test_schema_with_every_worksheet_is_parsed_without_warnings():
    with mock.patch.object(base.logger, 'log') as log:
        schema = PlainHandler()._parse_schemas('TEST', schema_workbook())

    log.assert_not_called()
    assert list(schema['schemas']) == ['study']
    assert schema['enums'] == {'sex': ['female', 'male']}
    assert list(schema['checklists']) == ['chk']
    assert list(schema['standards']) == ['s1']


@pytest.mark.parametrize(
    'sheet, key',
    [
        ('allowed_values', 'enums'),
        ('components', 'components'),
        ('standards', 'standards'),
        ('technologies', 'technologies'),
        ('term_mapping', 'term_mapping'),
    ],
)
def test_missing_optional_worksheet_is_logged_and_read_as_empty(sheet, key):
    with mock.patch.object(base.logger, 'log') as log:
        schema = PlainHandler()._parse_schemas('TEST', schema_workbook(drop=[sheet]))

    assert schema[key] == {}
    assert list(schema['schemas']) == ['study']
    assert (
        logged_warnings(log)[0]
        == f"Schema TEST: Worksheet '{sheet}' is missing, so it is read as empty."
    )
    assert all(call.kwargs['level'].name == 'WARNING' for call in log.call_args_list)


@pytest.mark.parametrize('sheet', ['checklists', 'data'])
def test_missing_required_worksheet_is_logged_as_an_error_and_stops_the_load(sheet):
    with mock.patch.object(base.logger, 'error') as error, pytest.raises(
        Exception, match=f"Schema TEST: required worksheet '{sheet}' is missing"
    ):
        PlainHandler()._parse_schemas('TEST', schema_workbook(drop=[sheet]))

    error.assert_called_once_with(
        f"Schema TEST: required worksheet '{sheet}' is missing"
    )


def test_subclass_can_use_other_worksheet_names():
    class RenamedHandler(PlainHandler):
        schema_sheets = {
            **SchemaHandler.schema_sheets,
            'enums': 'enums',
            'data': 'terms',
        }

    workbook = schema_workbook(rename={'allowed_values': 'enums', 'data': 'terms'})
    with mock.patch.object(base.logger, 'log') as log:
        schema = RenamedHandler()._parse_schemas('TEST', workbook)

    log.assert_not_called()
    assert schema['enums'] == {'sex': ['female', 'male']}
    assert list(schema['schemas']) == ['study']


def test_worksheet_set_to_none_is_read_as_empty_without_a_warning():
    class NoStandardsHandler(PlainHandler):
        schema_sheets = {**SchemaHandler.schema_sheets, 'standards': None}

    with mock.patch.object(base.logger, 'log') as log:
        schema = NoStandardsHandler()._parse_schemas(
            'TEST', schema_workbook(drop=['standards'])
        )

    log.assert_not_called()
    assert schema['standards'] == {}


def test_single_cell_handler_uses_the_default_worksheet_names():
    assert DefaultSchemaHandler.schema_sheets == SchemaHandler.schema_sheets


# Updating schemas

SCHEMA_URLS = {
    'COPO_SINGLE_CELL': {'url': 'single_cell.xlsx', 'version': '0.5'},
    'OTHER_SCHEMA': {'url': 'other.xlsx', 'version': '1.0'},
}


@pytest.fixture
def isolated_registry():
    with mock.patch.dict(registry._SCHEMA_CLASS_MAP, clear=False):
        yield


@override_settings(COPO_SCHEMA_URL=SCHEMA_URLS)
def test_each_schema_is_updated_by_its_own_handler(isolated_registry):
    class OtherHandler(SchemaHandler):
        pass

    register_schema_classes('OTHER_SCHEMA', handler=OtherHandler)
    calls = []

    def record(self, schema_name, url, version):
        calls.append((type(self), schema_name, url, version))

    with mock.patch.object(SchemaHandler, 'update_schema', record):
        update_all_schemas()

    assert calls == [
        (DefaultSchemaHandler, 'COPO_SINGLE_CELL', 'single_cell.xlsx', '0.5'),
        (OtherHandler, 'OTHER_SCHEMA', 'other.xlsx', '1.0'),
    ]


def test_update_schema_saves_with_the_handlers_own_data_access_class():
    collection = mock.MagicMock()

    class TestHandler(PlainHandler):
        schema_da_class = mock.MagicMock(
            return_value=mock.MagicMock(
                get_collection_handle=mock.MagicMock(return_value=collection)
            )
        )

    handler = TestHandler()
    with mock.patch.object(
        handler, '_load_schemas', return_value=schema_workbook()
    ) as load, mock.patch.object(
        handler, 'write_manifest'
    ) as write_manifest, mock.patch.object(
        handler, 'generate_jsonld'
    ) as generate_jsonld:
        handler.update_schema('TEST', 'test.xlsx', '1.2')

    load.assert_called_once_with('test.xlsx')
    [call] = collection.find_one_and_update.call_args_list
    assert call.args[0] == {'name': 'TEST'}
    saved = call.args[1]['$set']
    assert saved['version'] == '1.2'
    assert list(saved['schemas']) == ['study']
    write_manifest.assert_called_once_with(saved)
    generate_jsonld.assert_called_once_with(saved, None)


# The schema setting


def test_each_schema_setting_has_a_url_and_the_manifest_version():
    from django.conf import settings

    assert settings.COPO_SCHEMA_URL
    for schema_name, schema in settings.COPO_SCHEMA_URL.items():
        assert schema['version'] == settings.MANIFEST_VERSION[schema_name]
        # A schema that is not in the `COPO-schemas` repository yet is a local file
        assert schema['url'].startswith('https://') or (
            os.path.isfile(
                os.path.join(settings.BASE_DIR, schema['url'])
            )
        )
        assert schema['url'].endswith(f"_v{schema['version']}.xlsx")


def test_single_cell_schema_url_is_unchanged():
    from django.conf import settings

    version = settings.MANIFEST_VERSION['COPO_SINGLE_CELL']
    assert settings.COPO_SCHEMA_URL['COPO_SINGLE_CELL']['url'] == (
        'https://github.com/EarlhamInst/COPO-schemas/raw/refs/heads/main/'
        f'single_cell/singlecell_schema_main_v{version}.xlsx'
    )
