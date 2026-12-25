'''Classes for every schema that does not register its own.

The logic lives in common/schemas/schema_handlers/base.py. These subclasses
only set the pieces that belong to the schema submission app.
'''

from common.dal.schema_da import Schemas
from common.schemas.schema_handlers.base import (  # noqa: F401 (re-exported for tests and other apps)
    CHECKLIST_ID_COLUMN,
    CHECKLIST_SHEET_NAME,
    SchemaHandler,
    SchemaSpreadsheet,
    logger,
)

from .schema_checks import check_schema_sheets
from .validator import overall_validators, schema_validators
from .validator.validation_messages import MESSAGES


class DefaultSchemaHandler(SchemaHandler):
    schema_da_class = Schemas
    check_schema_sheets = staticmethod(check_schema_sheets)
    term_url_name = 'copo_schema_submission:display_term'


class DefaultSchemaSpreadsheet(SchemaSpreadsheet):
    schema_da_class = Schemas
    required_validators_module = schema_validators
    overall_validators_module = overall_validators
    messages = MESSAGES
