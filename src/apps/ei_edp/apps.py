from django.apps import AppConfig


class EiEdpConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'src.apps.ei_edp'

    def ready(self):
        # The EDP schema uses its own handler and spreadsheet classes instead
        # of the single-cell defaults (see `common/schemas/schema_handlers/registry.py`)
        from common.schemas.schema_handlers.registry import register_schema_classes

        from .utils.constants import EDP_SCHEMA_NAME
        from .utils.EDPSchemaHandler import EDPSchemaHandler, EDPSchemaSpreadsheet

        register_schema_classes(
            EDP_SCHEMA_NAME,
            handler=EDPSchemaHandler,
            spreadsheet=EDPSchemaSpreadsheet,
        )
