'''Look up the handler and spreadsheet classes, and the records collection, to use for schemas.

Every schema, like `COPO_SINGLE_CELL`, uses the default
classes and records collection unless it registers its own. Apps register
them in their `AppConfig.ready()` so, this module never imports an app:

    register_default_schema_classes(
        handler=..., spreadsheet=..., records_component='singlecell'
    )
    register_schema_classes(
        'SOME_SCHEMA', handler=..., spreadsheet=..., records_component='some_records'
    )

Callers can then ask for the class by schema name:

    get_schema_class(schema_name, SchemaClassType.HANDLER)().write_manifest(...)

A records component is the key in `common/dal/collections.py`'s
`COMPONENT_COLLECTIONS` of the MongoDB collection that stores the records
made from a schema's manifests (see `SchemaRecords`).
'''

from enum import Enum


class SchemaClassType(str, Enum):
    HANDLER = 'handler'
    SPREADSHEET = 'spreadsheet'


# Classes for schemas that need their keyed by schema name
_SCHEMA_CLASS_MAP = {}

# Classes for every schema that is not in `_SCHEMA_CLASS_MAP`
_DEFAULT_SCHEMA_CLASSES = {}

# Records components of schemas that store their records in their own collection
_RECORDS_COMPONENTS = {}

# Records component of every schema that is not in `_RECORDS_COMPONENTS`
_DEFAULT_RECORDS_COMPONENT = {}


def register_default_schema_classes(handler, spreadsheet, records_component=None):
    _DEFAULT_SCHEMA_CLASSES[SchemaClassType.HANDLER] = handler
    _DEFAULT_SCHEMA_CLASSES[SchemaClassType.SPREADSHEET] = spreadsheet
    if records_component is not None:
        _DEFAULT_RECORDS_COMPONENT['component'] = records_component


def register_schema_classes(
    schema_name, handler=None, spreadsheet=None, records_component=None
):
    # A class or records component that is not given falls back to the default
    classes = _SCHEMA_CLASS_MAP.setdefault(schema_name, {})
    if handler is not None:
        classes[SchemaClassType.HANDLER] = handler
    if spreadsheet is not None:
        classes[SchemaClassType.SPREADSHEET] = spreadsheet
    if records_component is not None:
        _RECORDS_COMPONENTS[schema_name] = records_component


def get_records_component(schema_name=None):
    # The records component of the schema, or the default one if no
    # schema is given e.g. when its records are looked up by study ID
    records_component = _RECORDS_COMPONENTS.get(
        schema_name, _DEFAULT_RECORDS_COMPONENT.get('component')
    )
    if records_component is None:
        raise LookupError(
            f'No records component is registered for schema {schema_name!r}. '
            'Register one with register_schema_classes() or '
            'register_default_schema_classes() in an AppConfig.ready().'
        )
    return records_component


def get_schemas_with_own_records_component():
    # {schema name: records component} of the schemas that store their
    # records in their own collection instead of the default one
    default = _DEFAULT_RECORDS_COMPONENT.get('component')
    return {
        schema_name: component
        for schema_name, component in _RECORDS_COMPONENTS.items()
        if component != default
    }


def get_all_records_components():
    # Every records component that schemas' records are stored in,
    # the default one first
    components = list(_DEFAULT_RECORDS_COMPONENT.values())
    for component in _RECORDS_COMPONENTS.values():
        if component not in components:
            components.append(component)
    return components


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
