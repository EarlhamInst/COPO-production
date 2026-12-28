import datetime
import time

import pandas as pd
from bson import ObjectId
from django.conf import settings
from django.contrib.auth.models import User

import common.schemas.utils.data_utils as d_utils
from common.dal.copo_base_da import DataSchemas
from common.dal.copo_da import DAComponent, DataFile, Description
from common.dal.profile_da import Profile, ProfileInfo
from common.dal.submission_da import Submission
from common.utils import helpers

# from hurry.filesize import size as hurrysize
from common.utils.logger import logger

from .copo_lookup_service import COPOLookup

# dictionary of components table id, gotten from the UI
table_id_dict = dict(  # publication="publication_table",
    person="person_table",
    sample="sample_table",
    datafile="datafile_table",
    # annotation="annotation_table",
    profile="profile_table",
)


def get_control_options(f, profile_id=None):
    # option values are typically defined as a list,
    # or in some cases (e.g., 'copo-multi-search'),
    # as a dictionary. However, option values could also be resolved or generated dynamically
    # using callbacks. Callbacks, essentially, define functions that resolve options data

    option_values = list()

    if f.get("control", "text") in ["copo-lookup", "copo-lookup2"]:
        return COPOLookup(
            accession=f.get('data', str()),
            data_source=f.get('data_source', str()),
            profile_id=profile_id,
        ).broker_component_search()['result']

    if "option_values" not in f:  # you shouldn't be here
        return option_values

    # return existing option values
    if isinstance(f["option_values"], list) and f["option_values"]:
        return f["option_values"]

    # resolve option values from a data source
    if f.get("data_source", str()):
        return COPOLookup(
            data_source=f.get('data_source', str()), profile_id=profile_id
        ).broker_data_source()

    if isinstance(f["option_values"], dict):
        if (
            f.get("option_values", dict())
            .get("callback", dict())
            .get("function", str())
        ):
            call_back_function = (
                f.get("option_values", dict())
                .get("callback", dict())
                .get("function", str())
            )
            parameter = (
                f.get("option_values", dict())
                .get("callback", dict())
                .get("parameter", dict())
            )
            provider = (
                f.get("option_values", dict())
                .get("callback", dict())
                .get("provider", str())
            )
            if provider:
                obj = _get_class(provider)
                option_values = getattr(obj, call_back_function)(**parameter)
        else:
            # e.g., multi-search has this format
            option_values = f["option_values"]
    return option_values


def _get_class(kls):
    parts = kls.split('.')
    # module = ".".join(parts[:-1])
    m = __import__(kls)
    for comp in parts[1:]:
        m = getattr(m, comp)
    return m


# @register.filter("generate_copo_form")
def generate_copo_form(
    da_object=DAComponent(),
    target_id=str(),
    component_dict=dict(),
    message_dict=dict(),
    profile_id=None,
    **kwargs,
):

    label_dict = get_labels()

    # da_object = DAComponent(component=component, profile_id=profile_id)
    component = da_object.component

    # if component in da_dict:
    #    da_object = da_dict[component](profile_id)

    form_value = component_dict

    # get record, if in edit mode
    if target_id:
        form_value = da_object.get_record(target_id)

    form_schema = list()

    schema = da_object.get_component_schema(**kwargs)

    # get schema fields
    for f in schema:
        if f.get("show_in_form", True):

            # if required, resolve data source for select-type controls,
            # i.e., if a callback is defined on the 'option_values' field
            if "option_values" in f or f.get("control", "text") in [
                "copo-lookup",
                "copo-lookup2",
            ]:
                f['data'] = form_value.get(f["id"].split(".")[-1], str())
                f["option_values"] = get_control_options(f, profile_id)

            # resolve values for unique items...
            # if a list of unique items is provided with the schema, use it, else dynamically
            # generate unique items based on the component records
            if "unique" in f and not f.get("unique_items", list()):
                f["unique_items"] = generate_unique_items(
                    component=component,
                    profile_id=profile_id,
                    elem_id=f["id"].split(".")[-1],
                    record_id=target_id,
                    **kwargs,
                )
            # filter based on sample type
            if component == "sample" and not filter_sample_type(form_value, f):
                continue

            form_schema.append(f)

    if form_value:
        form_value["_id"] = str(target_id)
    else:
        form_value = str()

    return dict(
        component_name=component,
        form_label=label_dict.get(component, dict()).get("label", str()),
        form_value=form_value,
        target_id=target_id,
        form_schema=form_schema,
        form_message=message_dict,
    )


# @register.filter("get_labels")
def get_labels():
    label_dict = dict(
        assembly=dict(label="Assembly"),
        publication=dict(label="Publication"),
        person=dict(label="Person"),
        sample=dict(label="Sample"),
        source=dict(label="Source"),
        profile=dict(label="Profile"),
        annotation=dict(label="Annotation"),
        datafile=dict(label="Datafile"),
        repository=dict(label="Repository"),
        taggedseq=dict(label="Tagged Sequence"),
        schema_records=dict(label="Single Cell"),
    )

    return label_dict


# @register.filter("filter_sample_type")
def filter_sample_type(form_value, elem):
    # filters UI elements based on sample type

    allowable = True
    default_type = "biosample"
    sample_types = list()

    for s_t in COPOLookup(data_source='sample_type_options').broker_data_source():
        sample_types.append(s_t["value"])

    if "sample_type" in form_value:
        default_type = form_value["sample_type"]

    if default_type not in elem.get("specifications", sample_types):
        allowable = False

    return allowable


# @register.filter("generate_unique_items")
def generate_unique_items(
    component=str(), profile_id=str(), elem_id=str(), record_id=str(), **kwargs
):
    da_object = DAComponent(component=component, profile_id=profile_id)
    action_type = kwargs.get("action_type", str())
    component_records = list()

    all_records = da_object.get_all_records()

    if action_type == "cloning":
        component_records = [x[elem_id] for x in all_records if elem_id in x]
    else:
        component_records = [
            x[elem_id]
            for x in all_records
            if elem_id in x and not str(x["_id"]) == record_id
        ]

    return component_records


# @register.filter("generate_server_side_table_records")
def generate_server_side_table_records(
    profile_id=str(), da_object=None, request=dict()
):
    # function generates component records for building an UI table using server-side processing
    # - please note that for effective data display,
    # all array and object-type fields (e.g., characteristics) are deferred to sub-table display.
    # please define such in the schema as "show_in_table": false and "show_as_attribute": true

    data_set = list()

    # assumes 10 records per page if length not set
    n_size = int(request.get("length", 10))
    draw = int(request.get("draw", 1))
    start = int(request.get("start", 0))

    # instantiate data access object
    # da_object = DAComponent(profile_id, component)

    return_dict = dict()

    records_total = da_object.get_collection_handle().count_documents(
        {'profile_id': profile_id, 'deleted': helpers.get_not_deleted_flag()}
    )

    # retrieve and process records
    filter_by = dict()

    if da_object.component == "datafile":
        # get all active bundles in the profile
        existing_bundles = Description().get_all_records_columns(
            projection=dict(_id=1),
            filter_by=dict(profile_id=profile_id, component=da_object.component),
        )
        existing_bundles = [str(x["_id"]) for x in existing_bundles]
        records_total = da_object.get_collection_handle().count_documents(
            {
                "$and": [
                    {
                        "profile_id": profile_id,
                        'deleted': helpers.get_not_deleted_flag(),
                    },
                    {
                        "$or": [
                            {"description_token": {"$in": [None, False, ""]}},
                            {"description_token": {"$nin": existing_bundles}},
                        ]
                    },
                ]
            }
        )

        filter_by = {
            "$or": [
                {"description_token": {"$in": [None, False, ""]}},
                {"description_token": {"$nin": existing_bundles}},
            ]
        }

    # get and filter schema elements based on displayable columns
    schema = [
        x
        for x in da_object.get_schema().get("schema_dict")
        if x.get("show_in_table", True)
    ]

    # build db column projection
    projection = [(x["id"].split(".")[-1], 1) for x in schema]

    # order by
    sort_by = request.get('order[0][column]', '0')
    sort_by = request.get('columns[' + sort_by + '][data]', '')
    sort_direction = request.get('order[0][dir]', 'asc')

    sort_by = '_id' if not sort_by else sort_by
    sort_direction = 1 if sort_direction == 'asc' else -1

    # search
    search_term = request.get('search[value]', '').strip()

    records = da_object.get_all_records_columns_server(
        sort_by=sort_by,
        sort_direction=sort_direction,
        search_term=search_term,
        projection=dict(projection),
        limit=n_size,
        skip=start,
        filter_by=filter_by,
    )

    records_filtered = records_total

    if search_term:
        records_filtered = da_object.get_collection_handle().count_documents(
            {
                'profile_id': profile_id,
                'deleted': helpers.get_not_deleted_flag(),
                'name': {'$regex': search_term, "$options": 'i'},
            }
        )

    if records:
        df = pd.DataFrame(records)

        df['record_id'] = df._id.astype(str)
        df["DT_RowId"] = df.record_id
        df.DT_RowId = 'row_' + df.DT_RowId
        df = df.drop('_id', axis='columns')

        for x in schema:
            x["id"] = x["id"].split(".")[-1]
            df[x["id"]] = (
                df[x["id"]].apply(resolve_control_output_apply, args=(x,)).astype(str)
            )

        data_set = df.to_dict('records')

    return_dict["records_total"] = records_total
    return_dict["records_filtered"] = records_filtered
    return_dict["data_set"] = data_set
    return_dict["draw"] = draw

    return return_dict


# @register.filter("generate_table_records")


def generate_table_records(
    profile_id=str(), da_object=None, record_id=str(), additional_columns=pd.DataFrame()
):
    # function generates component records for building an UI table - please note that for effective tabular display,
    # all array and object-type fields (e.g., characteristics) are deferred to sub-table display.
    # please define such in the schema as "show_in_table": false and "show_as_attribute": true
    columns = list()
    data_set = list()
    schema = list()

    # instantiate data access object

    if da_object.component == "sample":
        profile_type = Profile().get_type(profile_id=profile_id).lower()

        current_schema_version = (
            settings.MANIFEST_VERSION.get(profile_type.upper(), '')
            if profile_type
            else ''
        )

        get_dtol_fields = profile_type in helpers.get_tol_profile_types()
        # get and filter schema elements based on displayable columns and profile type
        if get_dtol_fields:
            schema = list()
            for x in da_object.get_schema().get("schema_dict"):
                if (
                    x.get("show_in_table", True)
                    and (
                        not x.get("specifications", [])
                        or profile_type in x.get("specifications", [])
                    )
                    and (
                        not x.get("manifest_version", "")
                        or current_schema_version in x.get("manifest_version", "")
                    )
                ):
                    schema.append(x)
    if not schema:
        for x in da_object.get_schema().get("schema_dict"):
            if x.get("show_in_table", True) and (
                da_object.component != 'sample'
                or da_object.component == 'sample'
                and (
                    "biosample" in x.get("specifications", [])
                    or "isasample" in x.get("specifications", [])
                )
            ):
                schema.append(x)

    # build db column projection
    projection = [(x["id"].split(".")[-1], 1) for x in schema]
    projection.append(("_id", 1))

    filter_by = dict()
    if record_id:
        filter_by["_id"] = ObjectId(str(record_id))

    # retrieve and process records
    records = da_object.get_all_records_columns(
        sort_by="date_modified",
        sort_direction=1,
        projection=dict(projection),
        filter_by=filter_by,
    )

    if len(records):
        df = pd.DataFrame(records)
        if "_id" in additional_columns:
            df = df.merge(additional_columns, on='_id', how="left")
            df = df.astype(object).fillna("")

        df['s_n'] = df.index

        df['record_id'] = df._id.astype(str)
        df["DT_RowId"] = df.record_id
        df.DT_RowId = 'row_' + df.DT_RowId
        df = df.drop('_id', axis='columns')

        columns.append(dict(data="record_id", visible=False))

        detail_dict = dict(
            className='summary-details-control detail-hover-message',
            orderable=False,
            data=None,
            title='',
            defaultContent='',
            width="5%",
        )
        columns.insert(0, detail_dict)

        df_columns = list(df.columns)

        for x in schema:
            x["id"] = x["id"].split(".")[-1]
            columns.append(
                dict(
                    data=x["id"],
                    title=x["label"],
                    defaultContent='',
                    render=(
                        "render_repo_accession('ena')"
                        if x["id"].lower().endswith("accession")
                        else ""
                    ),
                )
            )
            if x["id"] not in df_columns:
                df[x["id"]] = str()
            df[x["id"]] = df[x["id"]].astype(object).fillna('')

            if "dtol" not in x.get("specifications", []) or "asg" not in x.get(
                "specifications", []
            ):
                df[x["id"]] = df[x["id"]].apply(resolve_control_output_apply, args=(x,))

        data_set = df.to_dict('records')

    for name in additional_columns.columns:
        if name != '_id':
            columns.append(
                dict(
                    data=name,
                    title=name.upper().replace("_", " "),
                    render=(
                        "render_repo_accession('ena')"
                        if name.lower().endswith("accession")
                        else ""
                    ),
                )
            )

    return_dict = dict(dataSet=data_set, columns=columns)

    return return_dict


# @register.filter("generate_copo_profiles_data")


def generate_copo_profiles_data(profiles=list()):
    data_set = list()

    for pr in profiles:
        temp_set = list()
        temp_set.append({"header": "ID", "data": str(pr["_id"]), "key": "_id"})
        for f in Profile().get_schema().get("schema_dict"):
            if f.get("show_in_table", True):
                temp_set.append(
                    {
                        "header": f.get("label", str()),
                        "data": resolve_control_output(pr, f),
                        "key": f["id"].split(".")[-1],
                    }
                )
        # add whether this is a shared profile
        shared = dict()
        shared['header'] = None
        shared['data'] = pr.get('shared', False)
        shared['key'] = 'shared_profile'
        temp_set.append(shared)

        data_set.append(temp_set)

    return_dict = dict(dataSet=data_set)

    return return_dict


# @register.filter("get_submission_remote_url")


def get_submission_remote_url(submission_id=str()):
    """
    function generates the resource urls/identifiers to a submission in its remote location
    :param submission_id:
    :return:
    """

    result = dict(
        status='info',
        urls=list(),
        message="Remote identifiers not found or unspecified procedure.",
    )

    # get repository type, and use this to decide what to return

    try:
        repository = Submission().get_repository_type(submission_id=submission_id)
    except (IndexError, AttributeError) as error:
        logger.error(error)
        result['status'] = 'error'
        result['message'] = 'Could not retrieve record'
        return result

    # sacrificing an extra call to the db, based on what is needed, than dumping all accessions to memory
    if repository == "ena":
        doc = (
            Submission()
            .get_collection_handle()
            .find_one({"_id": ObjectId(submission_id)}, {"accessions.project": 1})
        )
        if not doc:
            return result

        prj = doc.get('accessions', dict()).get('project', list())
        if prj:
            result["urls"].append(
                f"https://{settings.ENA_URL_HOSTNAME}/ena/browser/view/"
                + prj[0].get("accession", str())
            )

    # generate for other repository types here

    return result


# @register.filter("generate_submission_datafiles_data")


def generate_submission_datafiles_data(submission_id=str()):
    """
    function returns submission datafiles
    :param submission_id:
    :return:
    """

    columns = list()
    data_set = list()

    columns.append(
        dict(
            className='summary-details-control detail-hover-message',
            orderable=False,
            data=None,
            title='',
            defaultContent='',
            width="5%",
        )
    )
    columns.append(dict(data="record_id", visible=False))
    columns.append(dict(data="name", title="Name"))

    try:
        submission_record = Submission().get_record(submission_id)
    except Exception as e:
        logger.exception(e)
        return dict(dataSet=data_set, columns=columns)

    submission_record = Submission().get_record(submission_id)
    bundle = submission_record.get("bundle", list())
    datafile_object_list = [ObjectId(datafile_id) for datafile_id in bundle]

    projection = dict(name=1)
    filter_by = dict()
    filter_by["_id"] = {'$in': datafile_object_list}

    records = DataFile().get_all_records_columns(
        sort_by='date_created',
        sort_direction=1,
        projection=projection,
        filter_by=filter_by,
    )

    if len(records):
        df = pd.DataFrame(records)
        df['s_n'] = df.index

        df['record_id'] = df._id.astype(str)
        df["DT_RowId"] = df.record_id
        df.DT_RowId = 'row_' + df.DT_RowId
        df = df.drop('_id', axis='columns')

        data_set = df.to_dict('records')

    return dict(dataSet=data_set, columns=columns)


# @register.filter("generate_submission_accessions_data")
def generate_submission_accessions_data(submission_id=str()):
    """
    method presents accession data in a tabular display friendly way
    great care should be taken here to manipulate accessions from different repositories,
    as they might be stored differently
    :param submission_id:
    :return:
    """

    columns = list()
    data_set = list()

    try:
        repository = Submission().get_repository_type(submission_id=submission_id)
    except Exception as e:
        logger.exception(e)
        return dict(
            dataSet=data_set,
            columns=columns,
            message="Could not retrieve repository type",
        )

    try:
        submission_record = (
            Submission()
            .get_collection_handle()
            .find_one({'_id': ObjectId(submission_id)}, {"accessions": 1})
        )
    except Exception as e:
        logger.exception(e)
        return dict(
            dataSet=data_set,
            columns=columns,
            message="Could not retrieve submission record",
        )

    accessions = submission_record.get("accessions", dict())

    if accessions:
        # -----------COLLATE ACCESSIONS FOR ENA SEQUENCE READS----------
        if repository == "ena":
            columns = [
                {"title": "Accession"},
                {"title": "Alias"},
                {"title": "Comment"},
                {"title": "Type"},
            ]

            for key, value in accessions.items():
                if isinstance(value, dict):  # single accession instance expected
                    data_set.append([value["accession"], value["alias"], str(), key])
                elif isinstance(value, list):  # multiple accession instances expected
                    for v in value:
                        if key == "sample":
                            data_set.append(
                                [
                                    v["sample_accession"],
                                    v["sample_alias"],
                                    v["biosample_accession"],
                                    key,
                                ]
                            )
                        else:
                            data_set.append([v["accession"], v["alias"], str(), key])

    return_dict = dict(dataSet=data_set, columns=columns, repository=repository)

    return return_dict


# @register.filter("generate_attributes")
def generate_attributes(da_object, target_id):
    # da_object = DAComponent(component=component)

    # if component in da_dict:
    #    da_object = da_dict[component]()

    # if da_object.component == "read":
    #    target_id = target_id.split("_")[0]

    # get and filter schema elements based on displayable columns
    if da_object.subcomponent:
        schema, record = da_object.get_table_attributes(target_id=target_id)

    else:
        schema = [
            x
            for x in da_object.get_schema(target_id=target_id).get("schema_dict")
            if x.get("show_as_attribute", False)
        ]

        # build db column projection
        projection = [(x["id"].split(".")[-1], 1) for x in schema]

        # account for description metadata in datafiles
        if da_object.component == "datafile":
            projection.append(('description', 1))

        filter_by = dict(_id=ObjectId(target_id))
        record = da_object.get_all_records_columns(
            projection=dict(projection), filter_by=filter_by
        )

        result = dict()

        if len(record):
            record = record[0]

            if da_object.component == "sample":  # filter based on sample type
                sample_types = [
                    s_t['value']
                    for s_t in COPOLookup(
                        data_source='sample_type_options'
                    ).broker_data_source()
                ]
                sample_type = record.get("sample_type", str())
                schema = [
                    x
                    for x in schema
                    if sample_type in x.get("specifications", sample_types)
                ]

            for x in schema:
                x['id'] = x["id"].split(".")[-1]

            if da_object.component == "datafile":
                key_split = "___0___"
                attributes = record.get("description", dict()).get("attributes", dict())
                stages = record.get("description", dict()).get("stages", list())

                datafile_attributes = dict()
                datafile_items = list()

                for st in stages:
                    for item in st.get("items", list()):
                        if str(item.get("hidden", False)).lower() == "false":
                            atrib_val = attributes.get(st["ref"], dict()).get(
                                item["id"], str()
                            )
                            item["id"] = st["ref"] + key_split + item["id"]
                            datafile_attributes[item["id"]] = atrib_val
                            datafile_items.append(item)

                record.update(datafile_attributes)
                schema = schema + datafile_items

    result = resolve_display_data(schema, record)

    return result


def resolve_control_output_apply(data, args):
    if args.get("type", str()) == "array":  # resolve array data types
        resolved_value = list()
        for d in data:
            resolved_value.append(get_resolver(d, args))
    elif args.get("type", str()) == "dict" and data:  # resolve object data types
        resolved_value = list()
        for key, value in data.items():
            resolved_value.append(key + " : " + get_resolver(value, args))
    else:  # non-array types
        resolved_value = get_resolver(data, args)

    return resolved_value


def resolve_control_output(data_dict, elem):
    resolved_value = str()

    key_split = elem["id"].split(".")[-1]
    if key_split in data_dict:
        # resolve array data types
        if elem.get("type", str()) == "array":
            resolved_value = list()
            data = data_dict[key_split]
            for d in data:
                resolved_value.append(get_resolver(d, elem))
        else:
            # non-array types
            resolved_value = get_resolver(data_dict[key_split], elem)

    return resolved_value


def get_resolver(data, elem):
    """
    function resolves data for UI display, by mapping control to a resolver function
    :param data:
    :param elem:
    :return:
    """
    if not data:
        return ""
    func_map = dict()
    func_map["copo-characteristics"] = resolve_copo_characteristics_data
    func_map["copo-comment"] = resolve_copo_comment_data
    func_map["copo-multi-select"] = resolve_copo_multi_select_data
    func_map["copo-multi-select2"] = resolve_copo_multi_select_data
    func_map["copo-general-ontoselect"] = resolve_copo_multi_select_data
    func_map["copo-single-select"] = resolve_copo_multi_select_data
    func_map["copo-multi-search"] = resolve_copo_multi_search_data
    func_map["copo-lookup"] = resolve_copo_lookup_data
    func_map["copo-lookup2"] = resolve_copo_lookup2_data
    func_map["select"] = resolve_select_data
    func_map["copo-button-list"] = resolve_select_data
    func_map["ontology term"] = resolve_ontology_term_data
    func_map["copo-select"] = resolve_copo_select_data
    func_map["datetime"] = resolve_datetime_data
    func_map["datafile-description"] = resolve_description_data
    func_map["date-picker"] = resolve_datepicker_data
    func_map["copo-datafile-id"] = resolve_copo_datafile_id_data
    func_map["copo_approval"] = resolve_copo_approval_data
    func_map["user_id"] = resolve_user_data
    func_map["upper_text"] = resolve_upper_text_data

    control = elem.get("control", "text").lower()
    if control in func_map:
        resolved_data = func_map[control](data, elem)
    else:
        resolved_data = resolve_default_data(data)

    return resolved_data


def resolve_display_data(datafile_items, datafile_attributes):
    data = list()
    columns = list()
    key_split = "___0___"
    object_controls = d_utils.get_object_array_schema()

    schema_df = pd.DataFrame(datafile_items)

    for index, row in schema_df.iterrows():
        resolved_data = resolve_control_output(datafile_attributes, dict(row.dropna()))
        label = row["label"]

        if row['control'] in object_controls.keys():
            # get object-type-control schema
            control_df = pd.DataFrame(object_controls[row['control']])
            control_df['id2'] = control_df['id'].apply(lambda x: x.split(".")[-1])

            if resolved_data:
                object_array_keys = [list(x.keys())[0] for x in resolved_data[0]]
                object_array_df = pd.DataFrame(
                    [dict(pair for d in k for pair in d.items()) for k in resolved_data]
                )

                for o_indx, o_row in object_array_df.iterrows():
                    # add primary header/value - first element in object_array_keys taken as header, second value
                    # e.g., category, value in material_attribute_value schema
                    # a slightly different implementation will be needed for an object-type-control
                    # that require a different display structure

                    class_name = key_split.join(
                        (row.id, str(o_indx), object_array_keys[1])
                    )
                    columns.append(
                        dict(
                            title=label + " [{0}]".format(o_row[object_array_keys[0]]),
                            data=class_name,
                        )
                    )
                    data.append({class_name: o_row[object_array_keys[1]]})

                    # add other headers/values e.g., unit in material_attribute_value schema
                    for subitem in object_array_keys[2:]:
                        class_name = key_split.join((row.id, str(o_indx), subitem))
                        columns.append(
                            dict(
                                title=control_df[
                                    control_df.id2.str.lower() == subitem.lower()
                                ]
                                .iloc[0]
                                .label,
                                data=class_name,
                            )
                        )
                        data.append({class_name: o_row[subitem]})
        else:
            # account for array types
            if row.get("type", "") == "array":
                for tt_indx, tt_val in enumerate(resolved_data):
                    shown_keys = (row["id"], str(tt_indx))
                    class_name = key_split.join(shown_keys)
                    columns.append(
                        dict(
                            title=label + " [{0}]".format(str(tt_indx + 1)),
                            data=class_name,
                        )
                    )

                    if isinstance(tt_val, list):
                        tt_val = ', '.join(tt_val)

                    data_attribute = dict()
                    data_attribute[class_name] = tt_val
                    data.append(data_attribute)
            else:
                shown_keys = row["id"]
                class_name = shown_keys
                columns.append(dict(title=label, data=class_name))
                val = resolved_data

                if isinstance(val, list):
                    val = ', '.join(val)

                data_attribute = dict()
                data_attribute[class_name] = val
                data.append(data_attribute)

    data_record = dict(pair for d in data for pair in d.items())

    # for k in columns:
    #     k["data"] = data_record[k["data"]]

    return dict(columns=columns, data_set=data_record)


def resolve_description_data(data, elem):
    attributes = data.get("attributes", dict())
    stages = data.get("stages", list())

    datafile_attributes = dict()
    datafile_items = list()
    key_split = "___0___"

    for st in stages:
        attributes[st["ref"]] = attributes.get(st["ref"], dict())
        for item in st.get("items", list()):
            if str(item.get("hidden", False)).lower() == "false":
                atrib_val = attributes.get(st["ref"], dict()).get(item["id"], str())
                item["id"] = st["ref"] + key_split + item["id"]
                datafile_attributes[item["id"]] = atrib_val
                datafile_items.append(item)

    return resolve_display_data(datafile_items, datafile_attributes)


def resolve_copo_characteristics_data(data, elem):
    schema = d_utils.get_copo_schema("material_attribute_value")

    resolved_data = list()

    for f in schema:
        if f.get("show_in_table", True):
            a = dict()
            if f["id"].split(".")[-1] in data:
                a[f["id"].split(".")[-1]] = resolve_ontology_term_data(
                    data[f["id"].split(".")[-1]], elem
                )
                resolved_data.append(a)

    return resolved_data


def resolve_copo_comment_data(data, elem):
    schema = d_utils.get_copo_schema("comment")

    resolved_data = list()

    for f in schema:
        if f.get("show_in_table", True):
            a = dict()
            if f["id"].split(".")[-1] in data:
                a[f["id"].split(".")[-1]] = data[f["id"].split(".")[-1]]
                resolved_data.append(a)

    if not resolved_data:
        resolved_data = str()
    elif len(resolved_data) == 1:
        resolved_data = resolved_data[0]
    return resolved_data


def resolve_copo_multi_select_data(data, elem):
    resolved_value = list()

    option_values = None

    if "option_values" in elem:
        option_values = get_control_options(elem)

    if data:
        if isinstance(data, str):
            data = data.split(",")

        data = [str(x) for x in data]

        if option_values:
            if isinstance(option_values[0], str):
                option_values = [dict(value=x, label=x) for x in option_values]

            o_df = pd.DataFrame(option_values)
            o_df.value = o_df.value.astype(str)
            resolved_value = list(o_df[o_df.value.isin(data)].label)

    return resolved_value


def resolve_copo_multi_search_data(data, elem):
    resolved_value = list()

    option_values = None

    if isinstance(data, list):
        data = ','.join(map(str, data))

    if "option_values" in elem:
        option_values = get_control_options(elem)

    if option_values and data:
        for d_v in data.split(","):
            resolved_value = resolved_value + [
                x[option_values["label_field"]]
                for x in option_values["options"]
                if d_v == x[option_values["value_field"]]
            ]

    return resolved_value


def resolve_copo_lookup_data(data, elem):
    resolved_value = str()

    elem['data'] = data
    option_values = get_control_options(elem)

    if option_values:
        resolved_value = option_values[0]['label']

    return resolved_value


def resolve_copo_lookup2_data(data, elem):
    resolved_value = str()

    elem['data'] = data
    option_values = get_control_options(elem, profile_id=None)

    if option_values:
        resolved_value = [
            x['label']
            + "<span class='copo-embedded' style='margin-left: 5px;' data-source='{"
            "data_source}' data-accession='{data_accession}' >"
            "<i title='click for related information' style='cursor: pointer;' class='fa "
            ""
            ""
            ""
            "fa-info-circle'></i></span>".format(
                data_source=elem['data_source'], data_accession=x['accession']
            )
            for x in option_values
        ]

    return resolved_value


def resolve_select_data(data, elem):
    option_values = None
    resolved_value = data

    if "option_values" in elem:
        option_values = get_control_options(elem)

    if option_values and data:
        for option in option_values:
            if isinstance(option, str):
                sv = option
                sl = option
            elif isinstance(option, dict):
                sv = option['value']
                sl = option['label']
            if str(sv) == str(data):
                resolved_value = sl

    return resolved_value


def resolve_ontology_term_data(data, elem):
    schema = DataSchemas.get_ui_template_node('COPO', 'ontology_annotation')

    resolved_data = list()

    for f in schema:
        if f.get("show_in_table", True):
            if f["id"].split(".")[-1] in data:
                resolved_data.append(data[f["id"].split(".")[-1]])

    if not resolved_data:
        resolved_data = str()
    elif len(resolved_data) == 1:
        resolved_data = resolved_data[0]
    return resolved_data


def resolve_copo_select_data(data, elem):
    return data


def resolve_datetime_data(data, elem):
    resolved_value = str()

    if data:
        if data.date:
            try:
                resolved_value = time.strftime('%a, %d %b %Y %H:%M', data.timetuple())
            except ValueError:
                pass
    return resolved_value


def resolve_datepicker_data(data, elem):
    resolved_value = str()
    if data:
        resolved_value = data
    return resolved_value


def resolve_copo_approval_data(data, elem, approval_schema=None):
    schema = approval_schema
    if not schema:
        schema = d_utils.get_copo_schema("approval")

    resolved_data = list()
    for f in schema:
        if f.get("show_in_table", True):
            # a = dict()
            if f["id"].split(".")[-1] in data:
                # a[f["label"]] = data[f["id"].split(".")[-1]]
                resolved_data.append(
                    ((f["label"] + ": ") if f["label"] else "")
                    + get_resolver(data[f["id"].split(".")[-1]], f)
                )
    return ",".join(resolved_data)


def resolve_user_data(data, elem):
    resolved_value = str()
    if data:
        user = User.objects.get(pk=data)
        resolved_value = user.first_name + " " + user.last_name
    return resolved_value


def resolve_copo_datafile_id_data(data, elem):
    resolved_data = dict()

    da_object = DAComponent(component="datafile")

    if data:
        datafile = da_object.get_record(data)
        resolved_data["recordLabel"] = datafile.get("name", str())
        resolved_data["recordID"] = data

    return resolved_data


def resolve_default_data(data):
    if type(data) == datetime.datetime:
        return data.strftime('%Y-%m-%d %H:%M:%S')
    else:
        return str(data)


def resolve_upper_text_data(data, elem):
    return data.upper() if data else ""


# @register.filter("generate_copo_profiles_counts")
def generate_copo_profiles_counts(profiles=list()):
    counts = ProfileInfo.get_profiles_counts(profiles)
    return [
        dict(profile_id=str(p['_id']), counts=counts.get(str(p['_id']), {}))
        for p in profiles
    ]
