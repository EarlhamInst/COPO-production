from django.apps import AppConfig


class CopoMiappeSubmissionConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'src.apps.copo_miappe_submission'

    def ready(self):
        # The MIAPPE schema uses its own handler and stores its records in
        # `MiappeCollection`. Its pages, uploads and submissions are the shared
        # ones in `copo_schema_submission`
        # (see `common/schemas/schema_handlers/registry.py`)
        from common.schemas.schema_handlers.registry import register_schema_classes

        from .utils.miappe_schema_classes import MiappeSchemaHandler

        register_schema_classes(
            'COPO_MIAPPE',
            handler=MiappeSchemaHandler,
            records_component='phenotyping',
        )
