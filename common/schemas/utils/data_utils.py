import json
import os
import uuid
import xml.etree.ElementTree as ET
from collections import namedtuple
from datetime import datetime, timedelta, tzinfo

from bson import ObjectId

import common.lookup.lookup as lookup
from common.lookup.resolver import RESOLVER
from common.utils import helpers

from .copo_isa_ena import ISAHelpers


class simple_utc(tzinfo):
    def tzname(self, **kwargs):
        return 'UTC'

    def utcoffset(self, dt):
        return timedelta(0)


def convert_string_to_boolean(string):
    # Convert string boolean to boolean
    return str(string).lower() in ('yes', 'true', 't', '1')


def convert_string_to_list(string):
    # Split the string into a list
    lst = string.split(',')
    lst = list(map(lambda x: x.strip().lower(), lst))

    # Remove any empty elements in the list e.g.
    # where 2 or more commas have been typed in error
    lst[:] = [x for x in lst if x]

    return lst


def convert_string_to_title_case(str):
    # Convert given a string to title case/sentence case
    return (
        str.title()
        .replace('_', ' ')
        .replace('Id', 'Identifier')
        .replace('accession', ' Accession')
        .replace('Sra', 'SRA')
        .replace('Seq', 'Sequence')
    )


def duration(hours):
    # e.g. '1 day', '36 hours', '30 days'
    if hours % 24:
        return f'{hours} hour' + ('s' if hours != 1 else '')
    days = hours // 24
    return f'{days} day' + ('s' if days != 1 else '')


def join_with_and(lst, conjunction='and'):
    # Handles lists with comma, 'and', 'or'
    if not lst:
        return []
    elif len(lst) == 1:
        return lst[0]
    elif len(lst) == 2:
        return f' {conjunction} '.join(lst)
    else:
        return ', '.join(lst[:-1]) + f' {conjunction} ' + str(lst[-1])


def render_html_list(lst, escape_html=False, list_type='ul'):
    # NB: This function should not have a full stop (.)
    # after it when it is used because the full stop will
    # end up alone on the next line in HTML.
    if not lst:
        return ''

    if list_type not in ['ul', 'ol']:
        # `ul` refers to a bullet list
        # `ol` refers to a numbered list
        list_type = 'ul'

    if escape_html:
        '''
        HTML characters should be escaped so that
        their plain/raw text is rendered in HTML.
        This prevents XSS attacks like interpreting
        the `<script>` tag as an actual HTML/JavaScript
        element rather than displaying it as text.
        '''
        from html import escape

        lst = [escape(item) for item in lst]

    return (
        f'<{list_type}>'
        + ''.join(f'<li>{item}</li>' for item in lst)
        + f'</{list_type}>'
    )


def render_repository_files_note(files_by_repository, repository):
    # Display a note indicating which repository each
    # data file will be deposited in, including files
    # submitted to other repositories.
    if not files_by_repository:
        return ''

    note = ''
    current = files_by_repository.get(repository)

    if current:
        note += (
            f"Data files submitted to <strong>{current['label']}</strong>: "
            f"{render_html_list(current['files'], escape_html=True)}"
        )

    for other_repository, other in files_by_repository.items():
        if other_repository == repository:
            continue
        note += (
            f"Data files submitted separately to <strong>{other['label']}</strong>: "
            f"{render_html_list(other['files'], escape_html=True)}"
        )
    return note


def json_to_object(data_object):
    # converts a dictionary to object
    data = ''
    if isinstance(data_object, dict):
        data = json.loads(
            json.dumps(data_object),
            object_hook=lambda d: namedtuple('X', d.keys())(*d.values()),
        )
    return data


def is_valid_uuid(value):
    # Check if string is a valid uuid
    try:
        uuid.UUID(str(value))
        return True
    except ValueError:
        return False


def is_valid_object_id(value):
    # Check if value is a valid ObjectId
    if ObjectId.is_valid(value):
        return True
    else:
        return False


def json_to_pytype(path_to_json, compatibility_mode=True):
    return helpers.json_to_pytype(path_to_json, compatibility_mode)


def get_sample_type_options():
    data = lookup.DROP_DOWNS_SOURCE.get('sample_type_options', str())
    if isinstance(data, str) and data:  # it's only a path, resolve to get actual data
        data = helpers.json_to_pytype(data)
    return data


def get_db_json_schema(component):
    '''
    function returns a JSON schema configuration given a component.
    Note: these are db models schemas, necessarily conforming to the JSON Schema specification and different from
    UI schemas, which provide the configuration that COPO UI schemas map to.
    :param component:
    :return:
    '''

    isa_path = RESOLVER['isa_json_db_models']

    # ...set other paths accordingly depending on where the actual files reside or, conceptually, the schema provider

    schema_dict = dict(
        publication=json_to_pytype(
            os.path.join(isa_path, 'publication_schema.json')
        ).get('properties', dict()),
        person=json_to_pytype(os.path.join(isa_path, 'person_schema.json')).get(
            'properties', dict()
        ),
        datafile=json_to_pytype(os.path.join(isa_path, 'data_schema.json')).get(
            'properties', dict()
        ),
        sample=json_to_pytype(os.path.join(isa_path, 'sample_schema.json')).get(
            'properties', dict()
        ),
        source=json_to_pytype(os.path.join(isa_path, 'source_schema.json')).get(
            'properties', dict()
        ),
        material=json_to_pytype(os.path.join(isa_path, 'material_schema.json')).get(
            'properties', dict()
        ),
        comment=json_to_pytype(os.path.join(isa_path, 'comment_schema.json')).get(
            'properties', dict()
        ),
        material_attribute_value=json_to_pytype(
            os.path.join(isa_path, 'material_attribute_value_schema.json')
        ).get('properties', dict()),
        material_attribute=json_to_pytype(
            os.path.join(isa_path, 'material_attribute_schema.json')
        ).get('properties', dict()),
        investigation=json_to_pytype(
            os.path.join(isa_path, 'investigation_schema.json')
        ).get('properties', dict()),
        ontology_annotation=json_to_pytype(
            os.path.join(isa_path, 'ontology_annotation_schema.json')
        ).get('properties', dict()),
        study=json_to_pytype(os.path.join(isa_path, 'study_schema.json')).get(
            'properties', dict()
        ),
        assay=json_to_pytype(os.path.join(isa_path, 'assay_schema.json')).get(
            'properties', dict()
        ),
        protocol=json_to_pytype(os.path.join(isa_path, 'protocol_schema.json')).get(
            'properties', dict()
        ),
        protocol_parameter=json_to_pytype(
            os.path.join(isa_path, 'protocol_parameter_schema.json')
        ).get('properties', dict()),
        factor=json_to_pytype(os.path.join(isa_path, 'factor_schema.json')).get(
            'properties', dict()
        ),
        factor_value=json_to_pytype(
            os.path.join(isa_path, 'factor_value_schema.json')
        ).get('properties', dict()),
        process=json_to_pytype(os.path.join(isa_path, 'process_schema.json')).get(
            'properties', dict()
        ),
        process_parameter_value=json_to_pytype(
            os.path.join(isa_path, 'process_parameter_value_schema.json')
        ).get('properties', dict()),
        ontology_source_reference=json_to_pytype(
            os.path.join(isa_path, 'ontology_source_reference_schema.json')
        ).get('properties', dict()),
    )

    return schema_dict.get(component, dict())


def get_isa_schema_xml(file_name):
    pth = RESOLVER['isa_xml_db_models']

    output_dict = dict(status=str(), content=str())

    try:
        output_dict['status'] = 'success'
        output_dict['content'] = ET.parse(os.path.join(pth, file_name))

    except:
        output_dict['status'] = 'error'
        output_dict['content'] = (
            'Could not find any resource that corresponds to the supplied parameter!'
        )

    return output_dict


def get_copo_schema(component, as_object=False):
    '''
    function retrieves a required UI schema from the DB.
    :param component: a key in the schema_dict to be retrieved
    :param as_object: True returns the schema as an object whose element can be accessed using the '.' notation. False
            for the traditional python dictionary access
    :return:
    '''
    from common.dal.copo_base_da import DataSchemas

    schema = DataSchemas.get_ui_template_node('COPO', component)

    if schema and as_object:
        schema = json_to_object(dict(fields=schema)).fields

    return schema


def object_type_control_map():
    '''
    function keeps a mapping of object type controls to schema names
    :return:
    '''
    control_dict = dict()
    control_dict['copo-characteristics'] = 'material_attribute_value'
    control_dict['ontology term'] = 'ontology_annotation'
    control_dict['copo-comment'] = 'comment'

    return control_dict


def get_object_array_schema():
    control_dict = dict()
    control_dict['copo-characteristics'] = get_copo_schema('material_attribute_value')
    control_dict['copo-comment'] = get_copo_schema('comment')

    return control_dict


def san_check(val):
    return val if val is not None else ''


def get_compliant_fields(component, project):
    schema = get_copo_schema(component)
    project = project.lower()

    compliant_fields = [
        x['id'].split('.')[-1]
        for x in schema
        if x.get('is_compliant', False)  # Field is compliant
        and project in x.get('specifications', [])
    ]

    return compliant_fields


def get_export_fields(component, project, manifest_version=None):
    # Get fields that are not sensitive and can be exported or displayed via the API
    schema = get_copo_schema(component)
    output = list()

    # Additional export fields that are not in the schema
    addtl_export_fields = [
        'copo_audit_type',
        'copo_id',
        'copo_profile_title',
        'last_bioimage_submitted',
    ]

    for x in schema:
        if x.get('show_in_api', False) and not x.get('is_sensitive', False):
            specs = x.get('specifications', [])

            # Get fields based on manifest version if provided
            if not manifest_version:
                # Get fields not based on manifest version
                valid_spec = not specs or project.lower() in specs
            else:
                valid_spec = not specs or (
                    project.lower() in specs
                    and manifest_version in x.get('manifest_version', [])
                )

            if valid_spec:
                # Check if the field already exists in the list
                field = x['id'].split('.')[-1]
                if field not in output:
                    output.append(field)

    # Inputs the additional export fields to the list
    output.extend(addtl_export_fields)
    return output


# def get_import_fields(component, project):
#     # Get fields that are sensitive or cannot be exported or displayed via the API
#     schema = get_copo_schema(component)
#     output = set()
#     for x in schema:
#         if not x.get('show_in_api', False) or x.get('is_sensitive', False):
#             if not x.get('specifications', list()) or project.lower() in x.get('specifications', list()):
#                 output.add(x['id'].split('.')[-1])
#     return list(output)


def get_non_compliant_fields(component, project):
    schema = get_copo_schema(component)
    project = project.lower()

    non_compliant_fields = [
        x['id'].split('.')[-1]
        for x in schema
        if not x.get('is_compliant', False)  # Field is non-compliant
        and project in x.get('specifications', [])
    ]

    return non_compliant_fields


def normalise(val):
    return val.strip().replace('_', ' ').lower()


class DecoupleFormSubmission:
    def __init__(self, auto_fields, schema):
        '''
        :param auto_fields: fields/values list from form submission
        :param schema: the particular schema used for resolving DB fields
        '''

        # clear None types
        auto_fields = {k: san_check(v) for k, v in auto_fields.items() if k}

        self.auto_fields = auto_fields
        self.schema = schema
        self.object_has_value = False
        self.global_key_split = '___0___'

    def get_schema_fields_updated_dict(self):
        '''
        this is an alternative to the '.' object version - converting to object '.' seems expensive
        :return:
        '''

        auto_dict = dict()

        for f in self.schema:
            f_id = f['id']
            f_type = f['type']
            f_control = f['control']
            if f_type == 'array':
                # handle array types
                value_list = list()

                object_type_control = object_type_control_map().get(
                    f_control.lower(), str()
                )

                if object_type_control:
                    # handle object type controls e.g., ontology term, comment

                    object_fields = get_copo_schema(object_type_control)

                    # get the primary data...and secondary data
                    primary_data = dict()
                    secondary_data_list = list()

                    for o_f in object_fields:
                        comp_key = f_id + '.' + o_f['id'].split('.')[-1]

                        # and even the field may very well be of type object, decouple further...
                        decoupled_list = self.decouple_object_dict(
                            comp_key, list(), o_f
                        )

                        # match decoupled elements
                        key_list = list()
                        key_value_list = list()

                        for key in decoupled_list:
                            if key in self.auto_fields.keys():

                                c = [
                                    k
                                    for k in self.auto_fields.keys()
                                    if k.startswith(key + self.global_key_split)
                                ]
                                if c:
                                    secondary_data_list.append(c)

                                key_split = (key.split(f_id + '.')[-1]).split('.')
                                if len(key_split) == 1:
                                    primary_data[key_split[0]] = self.auto_fields[key]
                                else:
                                    key_list.append(key_split[:-1])
                                    key_value_list.append(
                                        dict(
                                            keys=key_split, value=self.auto_fields[key]
                                        )
                                    )

                        if key_list:
                            object_model = self.form_object_model(dict(), key_list)

                            for kvl in key_value_list:
                                object_model = self.set_object_fields(
                                    object_model, kvl['keys'], kvl['value']
                                )

                            for kk, vv in object_model.items():
                                primary_data[kk] = vv

                    # don't save empty objects
                    self.object_has_value = False
                    self.has_value(primary_data)

                    if self.object_has_value:

                        # sanitise schema: make it compliant with schema provider's specifications
                        target_schema = get_db_json_schema(object_type_control)
                        if target_schema:
                            for kx in target_schema:
                                target_schema = ISAHelpers().resolve_schema_key(
                                    target_schema, kx, object_type_control, primary_data
                                )
                            value_list.append(target_schema)
                        else:
                            value_list.append(primary_data)

                    # sort secondary data
                    if secondary_data_list:
                        for s in secondary_data_list:
                            s.sort()

                        grouped_indx = list()
                        for i in range(0, len(secondary_data_list[0])):
                            h_indx = list()

                            for sdl in secondary_data_list:
                                h_indx.append(sdl[i])

                            grouped_indx.append(h_indx)

                        for g_i in grouped_indx:
                            primary_data = dict()
                            key_list = list()
                            key_value_list = list()

                            for key in g_i:
                                if key in self.auto_fields.keys():

                                    key_split = (key.split(f_id + '.')[-1]).split('.')
                                    if len(key_split) == 1:
                                        primary_data[
                                            (key_split[0]).rsplit(
                                                self.global_key_split, 1
                                            )[0]
                                        ] = self.auto_fields[key]
                                    else:
                                        key_list.append(key_split[:-1])
                                        key_split[-1] = key_split[-1].rsplit(
                                            self.global_key_split, 1
                                        )[0]
                                        key_value_list.append(
                                            dict(
                                                keys=key_split,
                                                value=self.auto_fields[key],
                                            )
                                        )

                            if key_list:
                                object_model = self.form_object_model(dict(), key_list)

                                for kvl in key_value_list:
                                    object_model = self.set_object_fields(
                                        object_model, kvl['keys'], kvl['value']
                                    )

                                for kk, vv in object_model.items():
                                    primary_data[kk] = vv

                            # don't save empty objects
                            self.object_has_value = False
                            self.has_value(primary_data)

                            if self.object_has_value:
                                # sanitise schema: make it compliant with schema provider's specifications
                                target_schema = get_db_json_schema(object_type_control)

                                if target_schema:
                                    for kx in target_schema:
                                        target_schema = ISAHelpers().resolve_schema_key(
                                            target_schema,
                                            kx,
                                            object_type_control,
                                            primary_data,
                                        )
                                    value_list.append(target_schema)
                                else:
                                    value_list.append(primary_data)

                    auto_dict[f_id.split('.')[-1]] = value_list
                else:
                    # handle array non-object type control

                    # get the primary field...and secondary data
                    if f_id in self.auto_fields.keys():
                        if type(self.auto_fields[f_id]) == list:
                            value_list = self.auto_fields[f_id]
                        else:
                            value_list.append(self.auto_fields[f_id])
                        secondary_data_list = [
                            k
                            for k in self.auto_fields.keys()
                            if k.startswith(f_id + self.global_key_split)
                        ]

                        # sort secondary data, keeping the input order
                        if secondary_data_list:
                            secondary_data_list.sort()

                            for sdl in secondary_data_list:
                                tmp_val = self.auto_fields.get(sdl, str()).strip()
                                if tmp_val:
                                    value_list.append(tmp_val)

                        auto_dict[f_id.split('.')[-1]] = value_list
            else:
                # handle non-array types
                object_type_control = object_type_control_map().get(
                    f_control.lower(), str()
                )

                if object_type_control:
                    # handle object type controls e.g., ontology term, comment

                    object_fields = get_copo_schema(object_type_control)

                    # get the data
                    primary_data = dict()

                    for o_f in object_fields:
                        comp_key = f_id + '.' + o_f['id'].split('.')[-1]

                        # and even the field may, also, very well be of type object, decouple further...
                        decoupled_list = self.decouple_object_dict(
                            comp_key, list(), o_f
                        )

                        # match decoupled elements
                        key_list = list()
                        key_value_list = list()

                        for key in decoupled_list:
                            if key in self.auto_fields.keys():

                                key_split = (key.split(f_id + '.')[-1]).split('.')
                                if len(key_split) == 1:
                                    primary_data[key_split[0]] = self.auto_fields[key]
                                else:
                                    key_list.append(key_split[:-1])
                                    key_value_list.append(
                                        dict(
                                            keys=key_split, value=self.auto_fields[key]
                                        )
                                    )

                        if key_list:
                            object_model = self.form_object_model(dict(), key_list)

                            for kvl in key_value_list:
                                object_model = self.set_object_fields(
                                    object_model, kvl['keys'], kvl['value']
                                )

                            for kk, vv in object_model.items():
                                primary_data[kk] = vv

                        # don't save empty objects
                        self.object_has_value = False
                        auto_dict[f_id.split('.')[-1]] = dict()

                        self.has_value(primary_data)

                        if self.object_has_value:
                            auto_dict[f_id.split('.')[-1]] = primary_data

                    # sanitise schema: make it compliant with schema provider's specifications
                    target_schema = get_db_json_schema(object_type_control)

                    if target_schema:
                        for kx in target_schema:
                            target_schema = ISAHelpers().resolve_schema_key(
                                target_schema, kx, object_type_control, primary_data
                            )
                        auto_dict[f_id.split('.')[-1]] = target_schema
                    else:
                        auto_dict[f_id.split('.')[-1]] = primary_data

                else:
                    # not an object type control

                    if f_id in self.auto_fields.keys():
                        auto_dict[f_id.split('.')[-1]] = self.auto_fields[f_id]

        return auto_dict

    def decouple_object_dict(self, comp_key, decoupled_list, field):
        '''
        this function mirrors the '.' notation function with similar name (without _dict)
        :param comp_key:
        :param decoupled_list:
        :param field:
        :return:
        '''
        base_key = comp_key

        object_type_control = object_type_control_map().get(
            field['control'].lower(), str()
        )

        if (
            object_type_control
        ):  # handle object type controls e.g., ontology term, comment
            object_fields = get_copo_schema(object_type_control)

            for o_f in object_fields:
                comp_key = base_key + '.' + o_f['id'].split('.')[-1]
                decoupled_list = self.decouple_object_dict(
                    comp_key, decoupled_list, o_f
                )
        else:
            decoupled_list.append(comp_key)

        return decoupled_list

    def set_object_fields(self, d, keys, val):
        out = d
        for k in keys[:-2]:
            out = out[k]
        out[keys[-2]][keys[-1]] = val

        return d

    def form_object_model(self, d, key_list):
        object_model = d
        for path in key_list:
            current_level = object_model
            for part in path:
                if part not in current_level:
                    current_level[part] = dict()
                current_level = current_level[part]

        return d

    def has_value(self, d):
        for k, v in d.items():
            if isinstance(v, dict):
                self.has_value(v)
            else:
                if v:
                    # set some global value
                    self.object_has_value = True
