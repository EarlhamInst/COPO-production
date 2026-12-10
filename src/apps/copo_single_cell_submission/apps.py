from django.apps import AppConfig


class CopoSingleCellConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'src.apps.copo_single_cell_submission'

    def ready(self):
        # Schemas use the single-cell classes and store their records in the
        # single-cell records collection unless they register their own
        from common.schemas.schema_handlers.registry import (
            register_default_schema_classes,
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
