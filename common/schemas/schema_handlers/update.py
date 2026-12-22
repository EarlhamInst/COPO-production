# Update each schema listed in `COPO_SCHEMA_URL` dictionary
# in `src/main_config/settings/data.py`.

from django.conf import settings

from common.utils.logger import logger

from .registry import SchemaClassType, get_schema_class


def update_all_schemas():
    for schema_name, schema in settings.COPO_SCHEMA_URL.items():
        # A schema that fails to update is logged so that the others are still updated
        try:
            handler = get_schema_class(schema_name, SchemaClassType.HANDLER)()
            handler.update_schema(schema_name, schema['url'], schema.get('version', ''))
        except Exception as e:
            logger.error(f'{schema_name} Failed to update schema: {str(e)}')
            logger.exception(e)
