import collections
import inspect
import json
import math
import os
import re
from io import BytesIO

import numpy as np
import pandas as pd
from django.conf import settings
from django.urls import reverse
from django_tools.middlewares import threadlocal as ThreadLocal
from openpyxl.utils.cell import get_column_letter
from pyld import jsonld

from common.lookup.copo_enums import Loglvl
from common.schema_versions.lookup import dtol_lookups as lookup
from common.schemas.utils.data_utils import render_html_list
from common.utils.helpers import build_unified_context, get_datetime
from common.utils.logger import logger
from common.utils.manifest_layout import (
    DATA_RANGE,
    DATA_START_ROW,
    DATA_VALUES_WORKSHEET_NAME,
    apply_field_dropdown_menu_options,
    apply_manifest_layout,
    bold_mandatory_header,
    protect_worksheet,
    remove_blank_rows,
    set_column_width,
    transpose_df,
)
from common.utils.notifications import notify_schema_status
from common.validators.validator import Validator

# Hidden sheet in generated manifests that records which
# checklist the manifest was made for
CHECKLIST_SHEET_NAME = 'copo_checklist'
CHECKLIST_ID_COLUMN = 'checklist_id'


class SchemaHandler:
    '''Load schema spreadsheets and create manifests from them.

    Subclasses set the schema-specific logic:
    - `schema_da_class`: data access class for the schema collection
    - `check_schema_sheets`: function returning quality warnings for the
      schema worksheets (once wrapped in `staticmethod`)
    - `term_url_name`: URL name of the view that displays a schema term
    - `schema_sheets`: worksheet names in the schema spreadsheet, if they
      differ from the defaults below
    '''

    schema_da_class = None
    check_schema_sheets = None
    term_url_name = None

    # Worksheets read from the schema spreadsheet, keyed by what they hold.
    # A subclass whose spreadsheet uses other worksheet names overrides this.
    # Set a name to None if the schema has no such worksheet: it is then
    # read as empty without a warning.
    schema_sheets = {
        'enums': 'allowed_values',
        'components': 'components',
        'standards': 'standards',
        'technologies': 'technologies',
        'term_mapping': 'term_mapping',
        'checklists': 'checklists',
        'checklists_filter': 'checklists_filter',
        'data': 'data',
    }

    # Worksheets that a schema cannot be parsed without
    REQUIRED_SCHEMA_SHEETS = ('checklists', 'data')

    # Worksheets that only some schemas have e.g. `checklists_filter` which
    # limits the checklists offered on a page. They are read as empty
    # without a warning when a schema does not have them
    OPTIONAL_SCHEMA_SHEETS = ('checklists_filter',)

    # Options passed to `pd.read_excel` for each worksheet
    SCHEMA_SHEET_READ_OPTIONS = {
        # Only empty cells are treated as missing values. Otherwise, pandas
        # treats allowed values such as 'None', 'NA' or 'null' as missing
        # values and they would be dropped from the dropdown menu options
        'enums': {'dtype': str, 'keep_default_na': False},
        'components': {'index_col': 'key'},
        'standards': {'index_col': 'key'},
        'technologies': {'index_col': 'key'},
        'term_mapping': {'index_col': 'copo_name'},
        'checklists': {'index_col': 'key'},
        'checklists_filter': {'dtype': str},
        'data': {},
    }

    # This is the field that the sample's name will be written to in a blank manifest.
    # 'None' means use the 'sample' component's identifier field from the schema
    sample_name_field = None

    def _validate_regrex(self, regex):
        if pd.isna(regex):
            return True

        try:
            re.compile(regex)
            return True
        except re.error:
            return False

    def _load_schemas(self, url):
        xls = pd.ExcelFile(url)
        return xls

    def _log_schema_warnings(self, schema_name, xls, extra_warnings=()):
        '''Log quality problems in the schema spreadsheet as warnings.
        They do not stop the schema loading;
        `extra_warnings` are logged with them (e.g. missing worksheets)
        '''
        sheets = {
            sheet: pd.read_excel(xls, sheet, dtype=str) for sheet in xls.sheet_names
        }
        warnings = list(extra_warnings)

        if self.check_schema_sheets is not None:
            warnings.extend(self.check_schema_sheets(sheets))

        for warning in warnings:
            logger.log(f'Schema {schema_name}: {warning}', level=Loglvl.WARNING)

        if warnings:
            logger.log(
                f'Schema {schema_name}: {len(warnings)} quality warnings.',
                level=Loglvl.WARNING,
            )

        return warnings

    def _read_schema_sheets(self, schema_name, xls):
        # Read the worksheets named in `schema_sheets`
        frames = {}
        missing_warnings = []

        for key, sheet_name in self.schema_sheets.items():
            if sheet_name is not None and sheet_name in xls.sheet_names:
                frames[key] = pd.read_excel(
                    xls, sheet_name, **self.SCHEMA_SHEET_READ_OPTIONS.get(key, {})
                )
                continue

            if key in self.REQUIRED_SCHEMA_SHEETS:
                message = (
                    f'Schema {schema_name}: required worksheet '
                    f"'{sheet_name or key}' is missing"
                )
                logger.error(message)
                raise Exception(message)

            if sheet_name is not None and key not in self.OPTIONAL_SCHEMA_SHEETS:
                missing_warnings.append(
                    f"Worksheet '{sheet_name}' is missing, so it is read as empty."
                )
            frames[key] = pd.DataFrame()

        return frames, missing_warnings

    def _parse_schemas(self, schema_name, xls):
        frames, missing_warnings = self._read_schema_sheets(schema_name, xls)
        enums_df = frames['enums']
        components_df = frames['components']
        standards_df = frames['standards']
        technology_df = frames['technologies']
        term_mapping_df = frames['term_mapping']
        checklist_df = frames['checklists']
        checklist_filter_df = frames['checklists_filter']
        schemas_df = frames['data']

        self._log_schema_warnings(schema_name, xls, missing_warnings)

        enums_dict = {}
        for c in enums_df.columns:
            a = enums_df[c][enums_df[c] != '']
            enums_dict[c] = a.to_list()

        component_schemas_dict = {}
        # validate the schema
        # no empty component_name, term_name, term_label, term_type
        # no duplicate name,label within a component with same version and term_name
        # check foreign key constraints
        # check valid regex

        schemas_df["regex_valid"] = schemas_df["term_regex"].apply(
            lambda x: self._validate_regrex(x)
        )
        if not schemas_df["regex_valid"].all():
            for c, row in schemas_df[schemas_df["regex_valid"] == False].iterrows():
                logger.error(
                    f"Invalid regex: {row['term_regex']} for {row['term_name']}"
                )
            raise Exception("Invalid regex")

        schemas_df = schemas_df.drop(columns=["regex_valid"])

        empty_values = ""
        column_names = ["component_name", "term_name", "term_label", "term_type"]
        for i, j in zip(*np.where(pd.isnull(schemas_df[column_names]))):
            empty_values = (
                empty_values + f"Empty value in '{column_names[j]}' at row {i+2} \n"
            )
        if empty_values:
            raise Exception(
                f'Empty values: {empty_values} in the schema. Please check the schema file.'
            )

        for checklist_id in checklist_df.index:
            # no duplicate name,label within a component with same version and term_name
            checklist_schema_df = schemas_df.drop(
                schemas_df[pd.isna(schemas_df[checklist_id])].index
            )
            checklist_schema_df = checklist_schema_df.reset_index()
            for c in (
                checklist_schema_df.groupby(["component_name", "term_name"])
                .size()
                .reset_index()
                .values
            ):
                if c[2] > 1:
                    raise Exception(
                        f'Duplicate term_name: "{c[1]}" within a component: "{c[0]}"  with same version: {checklist_id}.'
                    )

            for c in (
                checklist_schema_df.groupby(["component_name", "term_label"])
                .size()
                .reset_index()
                .values
            ):
                if c[2] > 1:
                    raise Exception(
                        f'Duplicate item_label: "{c[1]}" within a component: "{c[0]}"  with same version: {checklist_id}.'
                    )

            # check foreign key constraints
            identifier_map = {}
            referenced_df = checklist_schema_df.drop(
                checklist_schema_df[
                    pd.isna(checklist_schema_df["referenced_component"])
                ].index
            )

            for c, component_schema_df in checklist_schema_df.groupby(
                ["component_name"]
            ):
                logger.debug(
                    f"Processing identifier for component: {c} checklist: {checklist_id}"
                )
                identifier_df = component_schema_df.loc[
                    component_schema_df['identifier'], 'term_name'
                ]
                if not identifier_df.empty:
                    identifier_map[c[0]] = identifier_df.iloc[0]
                else:
                    logger.log(f"Identifier not found for {c[0]}")

            for c, row in referenced_df.iterrows():
                if (
                    row["referenced_component"]
                    and row["referenced_component"] not in identifier_map.keys()
                ):
                    raise Exception(
                        f"Referenced component: '{row['referenced_component']}' is missing"
                    )

        for c, component_schemas_df in schemas_df.groupby("component_name", sort=False):
            # component_schemas_df = schemas_df[schemas_df['component_name']== c]
            component_schemas_dict[c] = component_schemas_df.to_dict("records")

        schema_dict = {}
        schema_dict["schemas"] = component_schemas_dict
        schema_dict["enums"] = enums_dict
        schema_dict["standards"] = standards_df.to_dict("index")
        schema_dict["technologies"] = technology_df.to_dict("index")
        schema_dict["components"] = components_df.to_dict("index")
        schema_dict["checklists"] = checklist_df.to_dict("index")
        schema_dict["checklists_filter"] = checklist_filter_df.to_dict("records")
        schema_dict["term_mapping"] = term_mapping_df.to_dict("index")
        schema_dict["name"] = schema_name
        schema_dict["deleted"] = 0
        schema_dict["date_modified"] = get_datetime()

        return schema_dict

    def write_manifest(
        self,
        schema_definition,
        profile_id=None,
        checklist_id=None,
        schema_record=None,
        file_path=None,
        format="xlsx",
        request=None,
    ):

        schema_name = schema_definition["name"]
        schemas = schema_definition["schemas"]
        checklists = schema_definition["checklists"]
        # component_names = schema_definition["components"]

        # A manifest filled with a study's records is for the study's profile
        if not profile_id and schema_record is not None:
            profile_id = schema_record.get('profile_id')

        version = settings.MANIFEST_VERSION.get(schema_name, str())
        if version:
            version = "_v" + version

        for checklist in checklists.keys():
            if checklist_id and checklist_id != checklist:
                continue

            schema_checklist = checklist

            if not checklist_id or file_path is None:
                file_path = os.path.join(
                    settings.MANIFEST_PATH,
                    settings.MANIFEST_FILE_NAME.format(
                        schema_name + "_" + checklist, version
                    ),
                )

            data_validation_column_index = 0

            if format == "xlsx":
                with pd.ExcelWriter(path=file_path, engine='xlsxwriter') as writer:

                    for component_name, schema in schemas.items():
                        component_schema_df = pd.DataFrame.from_records(schema)
                        component_schema_df = component_schema_df.drop(
                            component_schema_df[
                                pd.isna(component_schema_df[schema_checklist])
                            ].index
                        )

                        if component_schema_df.empty:
                            continue

                        component_schema_df = component_schema_df.astype(object).fillna(
                            ""
                        )
                        component_schema_df["choice"] = component_schema_df[
                            component_schema_df["term_type"] == "enum"
                        ]["term_name"].apply(
                            lambda x: schema_definition.get("enums", []).get(x, [])
                        )
                        component_schema_df["mandatory"] = component_schema_df[
                            schema_checklist
                        ]
                        component_schema_df = component_schema_df.set_index(
                            keys="term_name"
                        )

                        # component_schema_df.sort_values(by=['mandatory','term_label'], inplace=True)
                        component_schema_df.loc[
                            component_schema_df["mandatory"] == "M", "term_label"
                        ] = component_schema_df["term_label"]
                        component_schema_df.loc[
                            component_schema_df["mandatory"] != "M", "term_label"
                        ] = (component_schema_df["term_label"] + " (optional)")

                        # Transpose label, description, example and an empty row for the manifest layout
                        component_schema_df_transposed = transpose_df(
                            component_schema_df,
                            [
                                "term_label",
                                "term_description",
                                "term_example",
                                "empty_column",
                            ],
                        )
                        component_data_df = pd.DataFrame()

                        if schema_record is not None:
                            component_data_df = pd.DataFrame.from_records(
                                schema_record["components"].get(component_name, [])
                            )
                            if not component_data_df.empty:
                                new_column_name = {
                                    field["term_name"]: field["term_label"]
                                    + (
                                        " (optional)"
                                        if field[schema_checklist] != 'M'
                                        else ""
                                    )
                                    for field in schema
                                    if field[schema_checklist] in ["M", "O"]
                                }
                                component_data_df = component_data_df.drop(
                                    columns=list(
                                        set(component_data_df.columns)
                                        - set(new_column_name.keys())
                                    ),
                                )
                                component_data_df = component_data_df.rename(
                                    columns=new_column_name
                                )

                                component_schema_df_transposed = pd.concat(
                                    [component_schema_df_transposed, component_data_df],
                                    axis=0,
                                )
                                component_schema_df_transposed = (
                                    component_schema_df_transposed.astype(
                                        object
                                    ).fillna("")
                                )

                        # sheet_name = component_names.get(component_name, {}).get("name", component_name)
                        # sheet_name = sheet_name[:31]
                        sheet_name = component_name
                        component_schema_df_transposed.to_excel(
                            writer, sheet_name=sheet_name, index=False, header=False
                        )

                        last_column_letter = get_column_letter(
                            len(component_schema_df_transposed.columns)
                        )

                        for index, field in component_schema_df.iterrows():
                            name = field["term_label"]
                            description = field.get("term_description", name)
                            type = field.get("term_type", "string")

                            if name not in component_schema_df_transposed.columns:
                                continue

                            column_index = (
                                component_schema_df_transposed.columns.get_loc(name)
                            )
                            column_letter = get_column_letter(column_index + 1)

                            # Set width of column based on the length of the field description
                            set_column_width(
                                writer,
                                sheet_name,
                                component_schema_df_transposed,
                                name,
                                description,
                            )

                            cell_start_end = DATA_RANGE % (
                                column_letter,
                                column_letter,
                            )

                            if field["mandatory"] == "M":
                                bold_mandatory_header(writer, sheet_name, column_letter)
                                # writer.sheets[sheet_name].write(f"{column_letter}1", name, cell_format)

                            if field["identifier"]:
                                prefix = field.get("identifier_prefix", "")
                                if prefix:
                                    starting_number = (
                                        DATA_START_ROW + component_data_df.shape[0]
                                        if not component_data_df.empty
                                        else DATA_START_ROW
                                    )
                                    cell_format = writer.book.add_format(
                                        {
                                            "bg_color": "#D3D3D3",
                                            'num_format': '0;–0;;@',
                                            "valign": "top",
                                        }
                                    )
                                    # writer.sheets[sheet_name].conditional_format(f'{column_letter}1', {'type': 'no_errors', 'format': cell_format})
                                    if column_letter != 'A':
                                        # writer.sheets[sheet_name].write_dynamic_array_formula(f'{column_letter}5:{column_letter}1000', '=IF(INDIRECT("A"&ROW())<>"",CONCAT("ABC",ROW()-4),"")')
                                        # if the cell is not empty, the formula will return empty string
                                        # writer.sheets[sheet_name].write_array_formula(f'{column_letter}{starting_number}:{column_letter}1000', f'{{=IF(ISBLANK(C{starting_number}:C1000)*ISBLANK(D{starting_number}:D1000),"", CONCATENATE("AAA", TEXT(ROW()-4,"0000")))}}')
                                        writer.sheets[sheet_name].write_array_formula(
                                            f'{column_letter}{starting_number}:{column_letter}100',
                                            f'{{=IF(ISBLANK(C{starting_number}:C100)*ISBLANK(D{starting_number}:D100)*ISBLANK(E{starting_number}:E100)*ISBLANK(F{starting_number}:F100), "" , CONCATENATE("{prefix}", TEXT(ROW()-4,"000")))}}',
                                            cell_format,
                                        )

                            if index == "study_id" and sheet_name != "study":
                                starting_number = 5
                                if not component_data_df.empty:
                                    studies = component_data_df[field["term_label"]]
                                    studies = [x for x in studies if x]
                                    starting_number = 5 + len(studies)
                                cell_format = writer.book.add_format(
                                    {
                                        "bg_color": "#D3D3D3",
                                        'num_format': '0;–0;;@',
                                        "valign": "top",
                                    }
                                )
                                # writer.sheets[sheet_name].conditional_format(f'{column_letter}1', {'type': 'no_errors', 'format': cell_format})   #COUNTBLANK(A2:Z2)=COLUMNS(A2:Z2)
                                writer.sheets[sheet_name].write_array_formula(
                                    f'{column_letter}{starting_number}:{column_letter}100',
                                    f'{{=IF(ISBLANK(C{starting_number}:C100)*ISBLANK(D{starting_number}:D100)*ISBLANK(E{starting_number}:E100)*ISBLANK(F{starting_number}:F100), "", IF(study!$A$5 <> "", study!$A$5, "" ))}}',
                                    cell_format,
                                )
                                # writer.sheets[sheet_name].write(f"{column_letter}1", name, cell_format)

                            elif field["referenced_component"]:
                                referenced_component = field["referenced_component"]
                                referenced_schema = schemas.get(
                                    referenced_component, []
                                )
                                referenced_schema_df = pd.DataFrame.from_records(
                                    referenced_schema
                                )
                                referenced_schema_df = referenced_schema_df.drop(
                                    referenced_schema_df[
                                        pd.isna(referenced_schema_df[schema_checklist])
                                    ].index
                                )
                                referenced_schema_df = (
                                    referenced_schema_df.reset_index()
                                )
                                if not referenced_schema_df.empty:
                                    referenced_field = referenced_schema_df.loc[
                                        referenced_schema_df['identifier']
                                    ]
                                    source = f'={referenced_component}!${get_column_letter(referenced_field.index[0] + 1)}$5:${get_column_letter(referenced_field.index[0] + 1)}$100'
                                    writer.sheets[sheet_name].data_validation(
                                        cell_start_end,
                                        {'validate': 'list', 'source': source},
                                    )

                            elif type == "string":
                                pass

                            elif type == "enum" and "choice" in field:
                                data_validation_column_letter = get_column_letter(
                                    data_validation_column_index + 1
                                )
                                data_validation_column_index = (
                                    apply_field_dropdown_menu_options(
                                        writer,
                                        sheet_name,
                                        field["term_label"],
                                        field["choice"],
                                        column_letter,
                                        data_validation_column_index,
                                        data_validation_column_letter,
                                    )
                                )

                            # Options that depend on the profile e.g. its samples
                            profile_options = self.get_profile_dropdown_options(
                                component_name, index, profile_id
                            )
                            if profile_options:
                                data_validation_column_index = (
                                    apply_field_dropdown_menu_options(
                                        writer,
                                        sheet_name,
                                        field["term_label"],
                                        profile_options,
                                        column_letter,
                                        data_validation_column_index,
                                        get_column_letter(
                                            data_validation_column_index + 1
                                        ),
                                    )
                                )

                        # Apply format to a spreadsheet file
                        apply_manifest_layout(writer, sheet_name, last_column_letter)

                    # Protect `data_values` worksheet
                    protect_worksheet(writer, "data_values", hide=True)
                    # write a secret worksheet to keep the checklist id
                    # The checklist ID is stored in a cell instead of in the sheet name because Excel
                    # limits sheet names to 31 characters and checklist IDs can be longer.
                    # Two columns are written because load_manifest() reads every sheet with
                    # converters for columns 0 and 1 which fails on a one-column sheet
                    secret_sheet = writer.book.add_worksheet(CHECKLIST_SHEET_NAME)
                    secret_sheet.write_row(0, 0, [CHECKLIST_ID_COLUMN, 'note'])
                    secret_sheet.write_row(
                        1,
                        0,
                        [
                            # The checklist the manifest is written for, also
                            # when every checklist's manifest is written
                            checklist,
                            'Used by COPO to check the manifest. Do not edit.',
                        ],
                    )
                    secret_sheet.protect()
                    secret_sheet.hide()

            elif format == "jsonld":

                url_prefix = settings.COPO_URL.get(settings.ENVIRONMENT_TYPE, "local")
                jsonld_data = {}

                context = []

                for component_name, schema in schemas.items():
                    component_schema_df = pd.DataFrame.from_records(schema)
                    component_schema_df = component_schema_df.drop(
                        component_schema_df[
                            pd.isna(component_schema_df[schema_checklist])
                        ].index
                    )
                    component_schema_df = component_schema_df.astype(object).fillna("")

                    if component_schema_df.empty:
                        continue

                for component_name, schema in schemas.items():

                    if not schema:
                        continue

                    if schema_record is not None:
                        component_data_df = pd.DataFrame.from_records(
                            schema_record["components"].get(component_name, [])
                        )

                        if not component_data_df.empty:
                            context.append(
                                request.build_absolute_uri(
                                    f"/media/assets/manifests/{schema_name}_{checklist}_{component_name}{version}.jsonld"
                                )
                            )
                            new_column_name = {
                                field["term_name"]: (
                                    url_prefix
                                    + reverse(
                                        self.term_url_name,
                                        args=[
                                            schema_definition["name"],
                                            field["term_name"],
                                        ],
                                    )
                                    if not field["term_reference"]
                                    or not isinstance(field["term_reference"], str)
                                    or field["term_type"] == "ontology"
                                    else field["term_reference"]
                                )
                                for field in schema
                                if field[schema_checklist] in ["M", "O"]
                            }

                            component_data_df = component_data_df.drop(
                                columns=list(
                                    set(component_data_df.columns)
                                    - set(new_column_name.keys())
                                ),
                            )
                            component_data_df = component_data_df.rename(
                                columns=new_column_name
                            )
                            component_data_df = component_data_df.astype(object).fillna(
                                ""
                            )
                            component_data_df["@type"] = url_prefix + reverse(
                                self.term_url_name,
                                args=[schema_definition["name"], component_name],
                            )
                            jsonld_data[
                                url_prefix
                                + reverse(
                                    self.term_url_name,
                                    args=[schema_definition["name"], component_name],
                                )
                            ] = component_data_df.to_dict("records")

                try:
                    unified_context_path = f"media/assets/manifests/{schema_name}_{checklist}_context{version}.jsonld"
                    build_unified_context(context, unified_context_path)
                    compacted = jsonld.compact(
                        jsonld_data, f'{url_prefix}/{unified_context_path}'
                    )
                except Exception as e:
                    logger.error(
                        f"Failed to generate JSON-LD for {schema_name} {checklist}: {str(e)}"
                    )
                    logger.exception(e)
                    continue

                if isinstance(file_path, BytesIO):
                    output_file = file_path
                else:
                    output_file = open(file_path, "w")
                # with output_file:
                output_file.write(bytes(json.dumps(compacted), 'utf-8'))

    def update_schema(self, schema_name, url, version=''):
        # Load one schema spreadsheet, save it and write its blank manifests
        xls = self._load_schemas(url)
        schema_definition = self._parse_schemas(schema_name, xls)
        schema_definition["version"] = version
        self.schema_da_class().get_collection_handle().find_one_and_update(
            {"name": schema_definition["name"]},
            {"$set": schema_definition},
            upsert=True,
        )
        self.write_manifest(schema_definition)
        self.generate_jsonld(schema_definition, None)

    def generate_jsonld(self, schema_definition, checklist_id=None):
        """
        Generate the JSON-LD context of each component of a schema.
        """
        # schemas = self.schema_da_class().get_schema(schema_name=schema_name, target_id=checklist_id)
        # schema_definition = self.schema_da_class().get_collection_handle().find_one({"name":schema_name})

        url_prefix = settings.COPO_URL.get(settings.ENVIRONMENT_TYPE, "local")
        checklists = schema_definition.get("checklists", {})

        schema_name = schema_definition["name"]
        version = settings.MANIFEST_VERSION.get(schema_name, str())
        if version:
            version = "_v" + version

        for id, checklist in checklists.items():
            if checklist_id and id != checklist_id:
                continue

            schemas = schema_definition.get("schemas", {})

            for component_name, schema in schemas.items():
                component_schema_df = pd.DataFrame.from_records(schema)
                component_schema_df = component_schema_df.drop(
                    component_schema_df[pd.isna(component_schema_df[id])].index
                )
                if component_schema_df.empty:
                    continue
                component_schema_df = component_schema_df.astype(object).fillna("")
                file_path = os.path.join(
                    settings.MANIFEST_PATH,
                    settings.MANIFEST_JSONLD_FILE_NAME.format(
                        schema_name, id, component_name, version
                    ),
                )

                context_for_checklist_component = {}
                # context_for_checklist_component[component_name]={"@id": f"{ei_url}/{component_name}", "@container": "@set"}
                context_for_checklist_component[component_name] = {
                    "@id": url_prefix
                    + reverse(
                        self.term_url_name,
                        args=[schema_definition["name"], component_name],
                    ),
                    "@container": "@set",
                }

                for _, row in component_schema_df.iterrows():
                    term_reference = row["term_reference"]
                    term_type = row["term_type"]
                    term_name = row["term_name"]

                    if term_reference and term_type != "ontology":
                        pass
                    elif not term_reference or term_type == "ontology":
                        term_reference = url_prefix + reverse(
                            self.term_url_name,
                            args=[schema_definition["name"], term_name],
                        )
                    else:
                        continue

                    context_for_checklist_component[term_name] = {"@id": term_reference}

                try:
                    compacted = jsonld.compact({}, context_for_checklist_component)
                except Exception as e:
                    logger.error(
                        f"Failed to generate JSON-LD context for {schema_name} {id} {component_name}: {str(e)}"
                    )
                    continue

                with open(file_path, "w") as output_file:
                    output_file.write(json.dumps(compacted))

    def get_sample_name_field(self, schema):
        if self.sample_name_field:
            return self.sample_name_field

        identifier_map = self.schema_da_class().get_identifier_map(schemas=schema)
        return identifier_map.get('sample', '')

    def get_profile_dropdown_options(self, component_name, term_name, profile_id):
        # Dropdown menu options for a manifest field that come from the profile
        # (e.g. the names of its samples) instead of the schema's allowed values.
        # `profile_id` is None when blank manifests are written for every profile.
        # By default, no field has any.
        return []

    def carry_over_existing_rows(
        self, profile_id, schemas, existing_record, schema_record
    ):
        # Retain existing spreadsheet rows that newly uploaded manifests usually
        # leave out by adding them to `schema_record`. By default, a manifest
        # upload replaces the existing rows so nothing is kept.
        pass

    # Hooks for the schema's page. Schemas that need different behaviour
    # override them in their handler

    # JavaScript files that the schema's page loads after the shared page
    # script e.g. for the schema's own buttons, as paths for `{% static %}`
    page_scripts = ()

    # Whether data files have to be uploaded before a manifest. If so, they
    # are listed among what the page asks for first
    requires_data_files = True

    def get_checklist_filter_values(self, profile):
        # Each dictionary of values is matched against the schema's `checklists_filter`
        # rows and a checklist is offered if it matches any of them.
        # By default, the checklists are filtered by the profile's values.
        return [profile]

    def get_page_context(self, profile, checklist_ids_by_filter):
        # Extra template context for the schema's page e.g. a `manifest_group`
        # dropdown menu (see `ProfileTypeHooks.get_sample_page_context`).
        # `checklist_ids_by_filter` pairs each dict from
        # `get_checklist_filter_values` with the checklist IDs that it matched.
        return {}

    def check_blank_manifest(self, profile, request_data):
        # Checks whether a blank manifest can be downloaded.
        # `request_data` is the request's POST data.
        return {'status': 'success', 'message': ''}

    def check_manifest_upload(self, profile, request_data):
        # Checks whether a manifest can be uploaded
        return {'status': 'success', 'message': ''}


class SchemaSpreadsheet:
    '''Reads, validates and collects an uploaded COPO schema manifest.

    Subclasses set the schema-specific pieces:
    - `schema_da_class`: data access class for the schema collection
    - `required_validators_module`: module whose `Validator` subclasses
      run on each worksheet
    - `overall_validators_module`: module whose `Validator` subclasses
      run across all worksheets
    - `messages`: messages shown to users, like `incorrect_manifest`
    '''

    schema_da_class = None
    required_validators_module = None
    overall_validators_module = None

    # ID of the element in the page's upload modal
    # that messages are shown in
    info_html_id = 'schema_info'

    # Messages shown to users. A subclass can replace them with its own
    messages = {
        'incorrect_manifest': (
            "The uploaded manifest does not match the expected format. "
            "Please check that you have selected the correct manifest type."
        ),
    }

    def __init__(
        self, file, profile_id, schema_name, checklist_id, component, validators=[]
    ):
        self.req = ThreadLocal.get_current_request()
        self.profile_id = profile_id
        self.checklist_id = checklist_id
        self.schema_name = schema_name
        self.data = {}
        self.new_data = {}
        self.component = component
        self.component_table = f"{self.component}_table"
        self.required_validators = []
        self.overall_validators = []
        self.symbiont_list = []
        self.validator_list = []
        self.schemas = None
        self.filenames = []
        if file:
            self.file = file

        # create list of required validators

        required = self.required_validators_module
        for element_name in dir(required):
            element = getattr(required, element_name)
            if (
                inspect.isclass(element)
                and issubclass(element, Validator)
                and not element.__name__ == "Validator"
            ):
                self.required_validators.append(element)

        required = self.overall_validators_module
        for element_name in dir(required):
            element = getattr(required, element_name)
            if (
                inspect.isclass(element)
                and issubclass(element, Validator)
                and not element.__name__ == "Validator"
            ):
                self.overall_validators.append(element)

        schema_definition = (
            self.schema_da_class()
            .get_collection_handle()
            .find_one(
                {"name": self.schema_name}, {"schemas": 1, "enums": 1, "components": 1}
            )
        )
        self.schemas = schema_definition["schemas"]
        self.schema_components = schema_definition.get("components", {})

        if self.schemas:
            for component in list(self.schemas.keys()):
                component_schema_df = pd.DataFrame.from_records(self.schemas[component])
                component_schema_df = component_schema_df.drop(
                    component_schema_df[
                        pd.isna(component_schema_df[self.checklist_id])
                    ].index
                )
                if component_schema_df.empty:
                    self.schemas.pop(component, None)
                    continue
                component_schema_df = component_schema_df.astype(object).fillna("")
                component_schema_df["choice"] = component_schema_df[
                    component_schema_df["term_type"] == "enum"
                ]["term_name"].apply(lambda x: schema_definition["enums"].get(x, []))
                component_schema_df["mandatory"] = component_schema_df[
                    self.checklist_id
                ]
                component_schema_df = component_schema_df.set_index(keys="term_name")

                self.schemas[component] = component_schema_df.to_dict("index")

    def get_filenames_from_manifest(self):
        # return list(self.data["File name"])
        file_map = {}
        msg = ""
        for component, df in self.new_data.items():
            schema = self.schemas[component]
            schema_df = pd.DataFrame(list(schema.values()))
            schema_file_df = schema_df.loc[
                schema_df['term_type'] == 'file', ["term_name"]
            ]
            if schema_file_df.empty:
                continue

            schema_file_checksum_df = schema_df.loc[
                schema_df['term_name'].isin(
                    [
                        name + "_checksum"
                        for name in schema_file_df["term_name"].tolist()
                    ]
                ),
                ["term_name"],
            ]
            if not schema_file_checksum_df.empty:
                schema_file_checksum_df["term_checksum"] = schema_file_checksum_df[
                    "term_name"
                ]
                schema_file_checksum_df["term_name"] = schema_file_checksum_df[
                    "term_name"
                ].str.replace("_checksum", "", regex=False)
                schema_file_df = schema_file_df.merge(
                    schema_file_checksum_df, on="term_name", how="left"
                )
                schema_file_df = schema_file_df.astype(object).fillna("")
            else:
                schema_file_df["term_checksum"] = ""

            for index, row in schema_file_df.iterrows():
                if row["term_checksum"]:
                    df2 = df[[row["term_name"], row["term_checksum"]]]
                else:
                    df2 = df[[row["term_name"]]]
                df2 = df2.dropna()
                for index2, row2 in df2.iterrows():
                    file_name = row2[row["term_name"]].strip()
                    if file_name:
                        if row["term_checksum"]:
                            file_checksum = row2[row["term_checksum"]].strip()
                            if file_checksum:
                                file_map[row2[row["term_name"]]] = file_checksum
                            else:
                                msg = (
                                    msg
                                    + "File name: "
                                    + file_name
                                    + f' is missing checksum <b>{row["term_checksum"]}</b> in the manifest.<br/>'
                                )

                        else:
                            file_map[file_name] = ""

        filelist = list(file_map.keys())

        # find duplicated files
        duplicated_files = [
            item for item, count in collections.Counter(filelist).items() if count > 1
        ]
        if duplicated_files:
            duplicated_files_html = [f'<strong>{f}</strong>' for f in duplicated_files]
            msg = (
                msg
                + "Duplicated data files found in the manifest: "
                + f"{render_html_list(duplicated_files_html)}"
            )

        if msg:
            return False, msg

        self.filename_map = file_map
        return file_map, msg

    def load_manifest(self, m_format):

        if self.profile_id is not None:
            notify_schema_status(
                data={"profile_id": self.profile_id},
                msg="Loading...",
                action="info",
                html_id=self.info_html_id,
                checklist_id=self.checklist_id,
            )

            try:
                # Read excel. Values keep their types until the zeros in the
                # first two columns are blanked then, all are converted to string
                if m_format == "xls":
                    self.data = pd.read_excel(
                        self.file,
                        keep_default_na=False,
                        na_values=lookup.NA_VALS,
                        sheet_name=None,
                        dtype=object,
                    )

                    if not isinstance(self.data, dict):
                        raise Exception(self.messages["incorrect_manifest"])

                    if not self.data:
                        raise Exception("It is an empty file")

                    # Each worksheet that users fill in has at least two columns.
                    # The hidden `data_values` sheet has a column for each long
                    # dropdown list so, it can have only one
                    if any(
                        len(df.columns) == 1 and not df.empty
                        for name, df in self.data.items()
                        if name != DATA_VALUES_WORKSHEET_NAME
                    ):
                        raise Exception(self.messages["incorrect_manifest"])

                    # A manifest must belong to the selected checklist.
                    # Manifests without a checklist sheet which is the secret sheet
                    # (i.e. older ones) are let through
                    checklist_sheet = self.data.pop(CHECKLIST_SHEET_NAME, None)
                    if checklist_sheet is not None:
                        manifest_checklist_id = (
                            str(checklist_sheet[CHECKLIST_ID_COLUMN].iloc[0]).strip()
                            if CHECKLIST_ID_COLUMN in checklist_sheet.columns
                            and not checklist_sheet.empty
                            else ''
                        )
                        if manifest_checklist_id != self.checklist_id:
                            raise Exception(self.messages["incorrect_manifest"])

                    # remove the data_values sheet which is used for dropdowns
                    self.data.pop(DATA_VALUES_WORKSHEET_NAME, None)
                else:
                    raise Exception(self.messages["incorrect_manifest"])

                # if self.data.empty:
                #    raise Exception("Empty file")

                for key, df in self.data.items():
                    # Zeros in the first two columns are read as blank.
                    # `infer_objects` keeps the format of columns that only have
                    # dates or decimals e.g. '2026-01-02' and '2.0' but it would
                    # change numbers in columns with missing values e.g. '3' to '3.0'
                    for column in df.columns[:2]:
                        values = df[column].mask(df[column] == 0, '')
                        inferred = values.infer_objects()
                        if not (
                            values.hasnans and pd.api.types.is_numeric_dtype(inferred)
                        ):
                            values = inferred
                        df[column] = values

                    df = df.loc[:, ~df.columns.str.contains('^Unnamed')]
                    df = df.apply(lambda x: x.astype("string"))
                    df = df.apply(lambda x: x.str.strip())

                    # Remove blank rows from the dataframe
                    df = remove_blank_rows(df)
                    self.data[key] = df

                # Remove worksheets that are empty after cleaning
                self.data = {k: v for k, v in self.data.items() if not v.empty}

                schema_definition = (
                    self.schema_da_class()
                    .get_collection_handle()
                    .find_one({"name": self.schema_name}, {"schemas": 1, "enums": 1})
                )

                # Retrieve the name of the checklist based on the checklist ID
                checklists = self.schema_da_class().get_checklists(
                    self.schema_name, checklist_id=self.checklist_id
                )
                checklist_name = checklists.get(self.checklist_id, {}).get('name')
                self.schemas = schema_definition["schemas"]

                if self.schemas:
                    for component in list(self.schemas.keys()):
                        component_schema_df = pd.DataFrame.from_records(
                            self.schemas[component]
                        )
                        component_schema_df = component_schema_df.drop(
                            component_schema_df[
                                pd.isna(component_schema_df[self.checklist_id])
                            ].index
                        )
                        if component_schema_df.empty:
                            self.schemas.pop(component, None)
                            continue
                        component_schema_df = component_schema_df.astype(object).fillna(
                            ""
                        )
                        component_schema_df["choice"] = component_schema_df[
                            component_schema_df["term_type"] == "enum"
                        ]["term_name"].apply(
                            lambda x: schema_definition["enums"].get(x, [])
                        )
                        component_schema_df["mandatory"] = component_schema_df[
                            self.checklist_id
                        ]
                        component_schema_df = component_schema_df.set_index(
                            keys="term_name"
                        )

                        self.schemas[component] = component_schema_df.to_dict("index")

                    for component, df in self.data.items():
                        if component not in self.schemas.keys():
                            raise Exception(self.messages["incorrect_manifest"])

                        # Check whether the uploaded manifest matches the intended
                        # manifest checklist dropdown menu option
                        expected_columns = set(
                            item['term_label']
                            for item in self.schemas[component].values()
                        )
                        uploaded_columns = set(
                            df.columns.str.replace(' (optional)', '', regex=False)
                        )
                        missing = expected_columns - uploaded_columns
                        total_expected = len(expected_columns)
                        match_ratio = (total_expected - len(missing)) / max(
                            total_expected, 1
                        )

                        if missing or match_ratio < 0.5:
                            raise Exception(
                                'The uploaded manifest does not match the '
                                'checklist selected from the dropdown menu, '
                                f'<strong>{checklist_name}</strong>. '
                                'Please upload the correct manifest or '
                                'choose the appropriate checklist option.'
                            )

                        starting_line = self.schema_components.get(component, {}).get(
                            "first_data_line_no", 2
                        )
                        df = df.iloc[1 + starting_line :]
                        self.data[component] = df
                        new_column_name = {
                            name: name.replace(" (optional)", "", -1)
                            for name in df.columns.values.tolist()
                        }
                        self.new_data[component] = df.rename(columns=new_column_name)
                        new_column_name = {
                            item["term_label"]: key
                            for key, item in self.schemas[component].items()
                        }
                        self.new_data[component] = self.new_data[component].rename(
                            columns=new_column_name
                        )
                        # self.new_data[component] = self.new_data[component].iloc[
                        #    3:
                        # ]  # remove the first 3 rows

            except Exception as e:
                # if error notify via web socket
                logger.exception(e)
                notify_schema_status(
                    data={"profile_id": self.profile_id},
                    msg="Unable to load file. " + str(e),
                    action="error",
                    html_id=self.info_html_id,
                    checklist_id=self.checklist_id,
                )
                return False
            return True

    def validate(self):
        flag = True
        errors = []
        warnings = []
        # self.isupdate = False
        """
        Validate mandatory field count only. Allow outdated files to pass through with warnings to minimize user friction 
        (avoiding the hassle of re-downloading the latest manifest).
        """
        missing_mandatory_column_count = 0

        skip_validation = False

        for component, df in self.new_data.items():
            if not skip_validation:
                for v in self.required_validators:
                    try:
                        errors, warnings, flag, missing_mandatory_column_count = v(
                            profile_id=self.profile_id,
                            schema=self.schemas[component],
                            component=component,
                            data=df,
                            fields=None,
                            errors=errors,
                            warnings=warnings,
                            flag=flag,
                            missing_mandatory_column_count=missing_mandatory_column_count,
                            first_data_line_no=self.schema_components.get(
                                component, {}
                            ).get("first_data_line_no", 2),
                        ).validate()

                        if missing_mandatory_column_count > 0:
                            flag = False
                            errors = [self.messages["incorrect_manifest"]]
                            warnings = []
                            skip_validation = True
                            break
                    except Exception as e:
                        logger.exception(e)
                        error_message = str(e).replace("<", "").replace(">", "")
                        flag = False
                        errors.append(error_message)
        if not skip_validation:
            for v in self.overall_validators:
                try:
                    errors, warnings, flag = v(
                        profile_id=self.profile_id,
                        schemas=self.schemas,
                        data=self.new_data,
                        fields=None,
                        errors=errors,
                        warnings=warnings,
                        flag=flag,
                    ).validate()
                except Exception as e:
                    logger.exception(e)
                    error_message = str(e).replace("<", "").replace(">", "")
                    flag = False
                    errors.append(error_message)

        # send warnings
        if warnings:
            logger.log(",".join(warnings))
            notify_schema_status(
                data={"profile_id": self.profile_id},
                msg="<br>".join(warnings),
                action="warning",
                html_id="warning_info2",
                checklist_id=self.checklist_id,
            )
        # if flag is false, compile list of errors
        if not flag:
            errors = list(map(lambda x: "<li>" + x + "</li>", errors))
            errors = "".join(errors)
            logger.log(errors)
            notify_schema_status(
                data={"profile_id": self.profile_id},
                msg="<h4>"
                + self.file.name
                + "</h4><h2>Errors</h2><ol>"
                + errors
                + "</ol>",
                action="error",
                html_id=self.info_html_id,
                checklist_id=self.checklist_id,
            )
            return False, errors

        for component, df in self.new_data.items():
            for column in df.columns:
                if column.startswith(Validator.PREFIX_4_NEW_FIELD):
                    self.data[column.removeprefix(Validator.PREFIX_4_NEW_FIELD)] = (
                        self.new_data[column]
                    )

        # if we get here we have a valid spreadsheet
        # notify_schema_status(data={"profile_id": self.profile_id}, msg="Spreadsheet is valid. Please click <b>Finish</b> to complete the upload.",
        #   action="success", html_id=self.info_html_id)

        return True, errors

    def collect(self):
        # create table data to show to the frontend from parsed manifest
        manifest_data = {}

        for component, df in self.data.items():
            # df = df.iloc[3:]  # remove the first 3 rows
            manifest_data[component] = []
            headers = list()
            for col in list(df.columns):
                headers.append(col)
            manifest_data[component].append(headers)
            for index, row in df.iterrows():
                r = list(row)
                for idx, x in enumerate(r):
                    if x is math.nan:
                        r[idx] = ""
                manifest_data[component].append(r)
        # store sample data in the session to be used to create mongo objects
        self.req.session[f"{self.component}_data"] = manifest_data
        self.req.session["checklist_id"] = self.checklist_id
        self.req.session["filename_map"] = self.filename_map

        notify_schema_status(
            data={"profile_id": self.profile_id, "components": list(self.data.keys())},
            msg=manifest_data,
            action="make_table",
            html_id=f"{self.component}_parse_table",
            checklist_id=self.checklist_id,
        )
