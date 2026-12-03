'''Look up the handler and spreadsheet classes to use for schemas.

Every schema, like `COPO_SINGLE_CELL` and `COPO_READ`, uses the default
classes unless it registers its own. Apps register their classes in their
`AppConfig.ready()` so, this module never imports an app:

    register_default_schema_classes(handler=..., spreadsheet=...)
    register_schema_classes('SOME_SCHEMA', handler=..., spreadsheet=...)

Callers can then ask for the class by schema name:

    get_schema_class(schema_name, SchemaClassType.HANDLER)().write_manifest(...)
'''

from enum import Enum


class SchemaClassType(str, Enum):
    HANDLER = 'handler'
    SPREADSHEET = 'spreadsheet'


# Classes for schemas that need their keyed by schema name
_SCHEMA_CLASS_MAP = {}

# Classes for every schema that is not in `_SCHEMA_CLASS_MAP`
_DEFAULT_SCHEMA_CLASSES = {}


def register_default_schema_classes(handler, spreadsheet):
    _DEFAULT_SCHEMA_CLASSES[SchemaClassType.HANDLER] = handler
    _DEFAULT_SCHEMA_CLASSES[SchemaClassType.SPREADSHEET] = spreadsheet


def register_schema_classes(schema_name, handler=None, spreadsheet=None):
    # A class that is not given falls back to the default for that type
    classes = _SCHEMA_CLASS_MAP.setdefault(schema_name, {})
    if handler is not None:
        classes[SchemaClassType.HANDLER] = handler
    if spreadsheet is not None:
        classes[SchemaClassType.SPREADSHEET] = spreadsheet


def get_schema_class(schema_name, class_type):
    class_type = SchemaClassType(class_type)
    schema_class = _SCHEMA_CLASS_MAP.get(schema_name, {}).get(class_type)
    if schema_class is None:
        schema_class = _DEFAULT_SCHEMA_CLASSES.get(class_type)
    if schema_class is None:
        raise LookupError(
            f'No {class_type.value} class is registered for schema {schema_name!r}. '
            'Register one with register_schema_classes() or '
            'register_default_schema_classes() in an AppConfig.ready().'
        )
    return schema_class
