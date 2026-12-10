from django.apps import AppConfig


class EiEdpConfig(AppConfig):
    default_auto_field = 'django.db.models.BigAutoField'
    name = 'src.apps.ei_edp'

    def ready(self):
        # The EDP schema uses its handler and spreadsheet classes instead
        # of the single-cell defaults and stores its records in `LIMSCollection`
        # instead of `SingleCellCollection`
        # (see `common/schemas/schema_handlers/registry.py`)
        from common.schemas.schema_handlers.registry import register_schema_classes

        from .utils.constants import EDP_SCHEMA_NAME
        from .utils.EDPSchemaHandler import EDPSchemaHandler, EDPSchemaSpreadsheet

        register_schema_classes(
            EDP_SCHEMA_NAME,
            handler=EDPSchemaHandler,
            spreadsheet=EDPSchemaSpreadsheet,
            records_component='lims',
        )

        # EDP profiles change shared pages and tasks with their own hooks
        # (see `src/apps/copo_core/profile_type_hooks.py`)
        from src.apps.copo_core.profile_type_hooks import register_profile_type_hooks

        from .utils.constants import EDP_PROFILE_TYPE

        # By dotted path so that the hooks' module is only imported when used
        register_profile_type_hooks(
            EDP_PROFILE_TYPE,
            'src.apps.ei_edp.utils.profile_type_hooks.EDPProfileTypeHooks',
        )

        # The LIMS submission button on EDP schema pages
        # (see `src/apps/copo_core/record_actions.py`)
        from src.apps.copo_core.record_actions import register_record_action

        from .utils.record_actions import submit_lims_sapio

        register_record_action('submit_lims_sapio', submit_lims_sapio)
