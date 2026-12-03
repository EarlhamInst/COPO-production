# Update each schema listed in `COPO_SCHEMA_URL` dictionary 
# in `src/main_config/settings/data.py`.

from django.conf import settings

from .registry import SchemaClassType, get_schema_class


def update_all_schemas():
    for schema_name, schema in settings.COPO_SCHEMA_URL.items():
        handler = get_schema_class(schema_name, SchemaClassType.HANDLER)()
        handler.update_schema(schema_name, schema['url'], schema.get('version', ''))
