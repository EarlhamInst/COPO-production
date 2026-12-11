from django.apps import AppConfig


class CopoSchemaSubmissionConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'src.apps.copo_schema_submission'

    def ready(self):
        # Schemas use the single-cell classes and store their records in the
        # single-cell records collection unless they register their own
        from common.schemas.schema_handlers.registry import (
            register_default_schema_classes,
            register_schema_classes,
        )

        from .utils.SingleCellSchemasHandler import (
            SingleCellSchemasHandler,
            SinglecellschemasSpreadsheet,
        )

        register_default_schema_classes(
            handler=SingleCellSchemasHandler,
            spreadsheet=SinglecellschemasSpreadsheet,
            records_component='singlecell',
        )

        # Built-in schemas without an app of their own that store their
        # records in their own collection. A schema with its own app
        # registers it there instead (e.g. `EI_EDP` in `ei_edp/apps.py`)
        for schema_name, records_component in BUILT_IN_SCHEMA_RECORDS_COMPONENTS.items():
            register_schema_classes(schema_name, records_component=records_component)


# {schema name: key in `common/dal/collections.py`'s `COMPONENT_COLLECTIONS`}
BUILT_IN_SCHEMA_RECORDS_COMPONENTS = {
    'COPO_IMAGE_REMBI': 'images',
    'COPO_IMAGE_STX_FISH': 'images',
    'COPO_READ': 'reads_schema',
}
