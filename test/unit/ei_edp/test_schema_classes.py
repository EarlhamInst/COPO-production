'''Unit tests for how the EDP schema plugs into the shared schema handling.

The EDP schema has its own handler and spreadsheet classes which extend the
shared single-cell ones (see `common/schemas/schema_handlers/`). They are
registered for the `EI_EDP` schema when the EDP app is ready.

An EDP method that is meant to replace a shared one must keep the shared
method's name. Otherwise, it is never called if the shared method is renamed.

To execute these tests, run: $ pytest test/unit/ei_edp/test_schema_classes.py
'''

import inspect

import pytest
from django.conf import settings

from common.schemas.schema_handlers.base import SchemaHandler, SchemaSpreadsheet
from common.schemas.schema_handlers.registry import SchemaClassType, get_schema_class
from src.apps.ei_edp.utils.constants import EDP_SCHEMA_NAME
from src.apps.ei_edp.utils.edp_schema_classes import (
    EDPSchemaHandler,
    EDPSchemaSpreadsheet,
)

# EDP helper methods that don't replace a shared method
EDP_ONLY_METHODS = {'_get_rows_to_keep', '_get_ws_rows'}


@pytest.mark.parametrize(
    'class_type, edp_class',
    [
        (SchemaClassType.HANDLER, EDPSchemaHandler),
        (SchemaClassType.SPREADSHEET, EDPSchemaSpreadsheet),
    ],
)
def test_edp_schema_uses_the_edp_classes(class_type, edp_class):
    assert get_schema_class(EDP_SCHEMA_NAME, class_type) is edp_class


@pytest.mark.parametrize(
    'edp_class, shared_class',
    [
        (EDPSchemaHandler, SchemaHandler),
        (EDPSchemaSpreadsheet, SchemaSpreadsheet),
    ],
)
def test_edp_methods_replace_shared_methods_with_the_same_signature(
    edp_class, shared_class
):
    for name, method in vars(edp_class).items():
        if not inspect.isfunction(method) or name in EDP_ONLY_METHODS:
            continue
        assert hasattr(shared_class, name), (
            f'{edp_class.__name__}.{name} does not replace any '
            f'{shared_class.__name__} method. Was the shared method renamed?'
        )
        assert inspect.signature(method) == inspect.signature(
            getattr(shared_class, name)
        )


def test_edp_manifest_upload_is_read_by_the_edp_spreadsheet():
    # The EDP manifest layout is different to the single-cell one
    assert 'load_manifest' in vars(EDPSchemaSpreadsheet)


def test_edp_schema_and_its_template_are_loaded_from_the_schemas_repository():
    version = settings.MANIFEST_VERSION[EDP_SCHEMA_NAME]

    assert settings.COPO_SCHEMA_URL[EDP_SCHEMA_NAME] == {
        'url': f'{settings.COPO_SCHEMAS_REPOSITORY_URL}/edp/edp_schema_main_v{version}.xlsx',
        'version': version,
        # EDP manifests are not listed by the API
        'in_api': False,
    }
    assert settings.COPO_SCHEMA_TEMPLATE_URL[EDP_SCHEMA_NAME]['url'] == (
        f'{settings.COPO_SCHEMAS_REPOSITORY_URL}/edp/edp_schema_template_v{version}.xlsx'
    )


def test_edp_manifests_are_not_listed_by_the_api():
    from src.apps.api.views.manifest_view import get_api_schemas

    assert 'EI_EDP' not in get_api_schemas().values()
