'''Single-cell schema classes.

The logic lives in common/schemas/schema_handlers/base.py, which other
schema-based submissions share. These subclasses only set the pieces that
belong to the single-cell app.
'''

from common.schemas.schema_handlers.base import (  # noqa: F401 (re-exported for tests and other apps)
    CHECKLIST_ID_COLUMN,
    CHECKLIST_SHEET_NAME,
    SchemaHandler,
    SchemaSpreadsheet,
    l,
)

from .da import SinglecellSchemas
from .schema_checks import check_schema_sheets
from .validator import SingleCellOverallValidators, SingleCellSchemaValidators
from .validator.validation_messages import MESSAGES


class SingleCellSchemasHandler(SchemaHandler):
    schema_da_class = SinglecellSchemas
    check_schema_sheets = staticmethod(check_schema_sheets)
    term_url_name = 'copo_single_cell_submission:display_term'


class SinglecellschemasSpreadsheet(SchemaSpreadsheet):
    schema_da_class = SinglecellSchemas
    required_validators_module = SingleCellSchemaValidators
    overall_validators_module = SingleCellOverallValidators
    messages = MESSAGES
