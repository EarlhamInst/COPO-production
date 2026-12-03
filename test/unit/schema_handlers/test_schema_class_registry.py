'''Unit tests for the shared schema classes in `common/schemas/schema_handlers`.

Schemas use the single-cell classes unless they register their own; the
single-cell app registers those defaults in its `AppConfig.ready()`. The
shared base classes take their schema-specific pieces like data access class,
schema checks, validators and term URL, from the subclass, so `common/` never
imports the single-cell app.
'''

from unittest import mock

import pytest

from common.schemas.schema_handlers import registry
from common.schemas.schema_handlers.base import SchemaHandler, SchemaSpreadsheet
from common.schemas.schema_handlers.registry import (
    SchemaClassType,
    get_schema_class,
    register_default_schema_classes,
    register_schema_classes,
)
from src.apps.copo_single_cell_submission.utils.da import SinglecellSchemas
from src.apps.copo_single_cell_submission.utils.schema_checks import check_schema_sheets
from src.apps.copo_single_cell_submission.utils.SingleCellSchemasHandler import (
    SingleCellSchemasHandler,
    SinglecellschemasSpreadsheet,
)
from src.apps.copo_single_cell_submission.utils.validator import (
    SingleCellOverallValidators,
    SingleCellSchemaValidators,
)


class OtherHandler(SchemaHandler):
    pass


class OtherSpreadsheet(SchemaSpreadsheet):
    pass


@pytest.fixture
def isolated_registry():
    # Restore the registry after each test so registrations do not leak
    with mock.patch.dict(registry._SCHEMA_CLASS_MAP, clear=False), mock.patch.dict(
        registry._DEFAULT_SCHEMA_CLASSES, clear=False
    ):
        yield


# Registry


@pytest.mark.parametrize(
    'schema_name', ['COPO_SINGLE_CELL', 'COPO_IMAGE_REMBI', 'ANY_OTHER_SCHEMA']
)
def test_schemas_use_the_single_cell_classes_by_default(schema_name):
    # Registered by CopoSingleCellConfig.ready() when Django starts
    assert (
        get_schema_class(schema_name, SchemaClassType.HANDLER)
        is SingleCellSchemasHandler
    )
    assert (
        get_schema_class(schema_name, SchemaClassType.SPREADSHEET)
        is SinglecellschemasSpreadsheet
    )


def test_class_type_can_be_given_as_a_string():
    assert get_schema_class('COPO_SINGLE_CELL', 'handler') is SingleCellSchemasHandler


def test_registered_schema_uses_its_own_classes(isolated_registry):
    register_schema_classes(
        'OTHER_SCHEMA', handler=OtherHandler, spreadsheet=OtherSpreadsheet
    )

    assert get_schema_class('OTHER_SCHEMA', SchemaClassType.HANDLER) is OtherHandler
    assert (
        get_schema_class('OTHER_SCHEMA', SchemaClassType.SPREADSHEET)
        is OtherSpreadsheet
    )
    # Other schemas are unaffected
    assert (
        get_schema_class('COPO_SINGLE_CELL', SchemaClassType.HANDLER)
        is SingleCellSchemasHandler
    )


def test_registered_schema_falls_back_to_the_default_for_a_class_it_does_not_give(
    isolated_registry,
):
    register_schema_classes('OTHER_SCHEMA', handler=OtherHandler)

    assert get_schema_class('OTHER_SCHEMA', SchemaClassType.HANDLER) is OtherHandler
    assert (
        get_schema_class('OTHER_SCHEMA', SchemaClassType.SPREADSHEET)
        is SinglecellschemasSpreadsheet
    )


def test_missing_default_raises_a_clear_error(isolated_registry):
    registry._DEFAULT_SCHEMA_CLASSES.clear()

    with pytest.raises(
        LookupError,
        match="No handler class is registered for schema 'COPO_SINGLE_CELL'",
    ):
        get_schema_class('COPO_SINGLE_CELL', SchemaClassType.HANDLER)


def test_defaults_can_be_replaced(isolated_registry):
    register_default_schema_classes(handler=OtherHandler, spreadsheet=OtherSpreadsheet)

    assert get_schema_class('COPO_SINGLE_CELL', SchemaClassType.HANDLER) is OtherHandler


def test_unknown_class_type_is_rejected():
    with pytest.raises(ValueError):
        get_schema_class('COPO_SINGLE_CELL', 'validator')


# Single-cell subclasses


def test_single_cell_classes_extend_the_shared_base_classes():
    assert issubclass(SingleCellSchemasHandler, SchemaHandler)
    assert issubclass(SinglecellschemasSpreadsheet, SchemaSpreadsheet)


def test_single_cell_handler_sets_its_schema_specific_pieces():
    handler = SingleCellSchemasHandler()

    assert handler.schema_da_class is SinglecellSchemas
    assert handler.check_schema_sheets is check_schema_sheets
    assert handler.term_url_name == 'copo_single_cell_submission:display_term'


def test_single_cell_spreadsheet_loads_the_single_cell_validators():
    # The spreadsheet reads the schema's checklist from the database
    with mock.patch(
        'common.schemas.schema_handlers.base.ThreadLocal'
    ), mock.patch.object(
        SinglecellSchemas, 'get_collection_handle'
    ) as get_collection_handle:
        get_collection_handle.return_value.find_one.return_value = {
            'schemas': {},
            'enums': {},
            'components': {},
        }
        spreadsheet = SinglecellschemasSpreadsheet(
            file=None,
            profile_id='p',
            schema_name='COPO_SINGLE_CELL',
            checklist_id='c',
            component='singlecell',
        )

    assert spreadsheet.schema_da_class is SinglecellSchemas
    assert spreadsheet.required_validators
    assert spreadsheet.overall_validators
    assert {v.__module__ for v in spreadsheet.required_validators} == {
        SingleCellSchemaValidators.__name__
    }
    assert {v.__module__ for v in spreadsheet.overall_validators} == {
        SingleCellOverallValidators.__name__
    }


def test_shared_base_module_does_not_import_the_single_cell_app():
    import common.schemas.schema_handlers.base as base
    import common.schemas.schema_handlers.registry as registry_module

    for module in (base, registry_module):
        source = open(module.__file__).read()
        assert 'src.apps' not in source
        assert 'copo_single_cell_submission' not in source
