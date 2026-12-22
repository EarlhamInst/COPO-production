from io import BytesIO

import pandas as pd
from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.http import Http404, HttpResponse, JsonResponse
from django.shortcuts import render
from django.urls import reverse
from pymongo import ReturnDocument

import common.repositories.ena.upload.file_transfer as tx
from common.dal.copo_da import DataFile
from common.dal.mongo_util import cursor_to_list
from common.dal.profile_da import Profile
from common.dal.sample_da import Sample
from common.dal.schema_da import (
    ADDITIONAL_COLUMNS_PREFIX_DEFAULT_VALUE,
    SchemaRecords,
    Schemas,
)
from common.dal.submission_da import Submission
from common.s3.checksum import verify_s3_checksums
from common.s3.s3Connection import S3Connection as s3
from common.schemas.schema_handlers.registry import SchemaClassType, get_schema_class
from common.schemas.utils.data_utils import render_html_list
from common.utils.helpers import get_datetime, get_deleted_flag, get_not_deleted_flag
from common.utils.logger import logger
from common.utils.notifications import notify_singlecell_status
from src.apps.copo_core.models import Component
from src.apps.copo_core.views import web_page_access_checker

from .utils.copo_single_cell import generate_singlecell_record
from .utils.upload_paths import (
    UploadFolderNotSetError,
    get_local_upload_path,
    get_upload_folder,
)


@login_required
@web_page_access_checker
def parse_singlecell_spreadsheet(request, profile_id, schema_name):
    # profile_id = request.session["profile_id"]
    notify_singlecell_status(
        data={"profile_id": profile_id},
        msg='',
        action="info",
        html_id="singlecell_info",
    )
    # method called by rest
    if not request.FILES:
        return HttpResponse(status=400, content="Please upload a manifest file.")

    file = request.FILES["file"]
    checklist_id = request.POST["checklist_id"]

    name = file.name
    error_msg = "Spreadsheet is not valid, please check the errors in the manifest."

    required_validators = []
    '''
    required = dict(globals().items())["required_validators"]
    for element_name in dir(required):
        element = getattr(required, element_name)
        if inspect.isclass(element) and issubclass(element, Validator) and not element.__name__ == "Validator":
            required_validators.append(element)
    '''
    spreadsheet_class = get_schema_class(schema_name, SchemaClassType.SPREADSHEET)
    singlecell = spreadsheet_class(
        file=file,
        profile_id=profile_id,
        schema_name=schema_name,
        checklist_id=checklist_id,
        component="singlecell",
        validators=required_validators,
    )
    s3obj = s3()
    if name.endswith("xlsx") or name.endswith("xls"):
        fmt = 'xls'
    else:
        msg = "Please make sure your manifest is in xls or xlsx format"
        notify_singlecell_status(
            data={"profile_id": profile_id},
            msg=msg,
            action="error",
            html_id="singlecell_info",
            checklist_id=checklist_id,
        )
        return HttpResponse(status=415, content=msg)

    if singlecell.load_manifest(fmt):
        logger.log("Single cell manifest loaded")
        validate_result, errors = singlecell.validate()
        if validate_result:
            is_warning = False
            logger.log("About to collect Single cell manifest")

            # check s3 for bucket and files files
            bucket_name = profile_id
            # bucket_name = request.user.username
            file_name_map, msg = singlecell.get_filenames_from_manifest()

            if not file_name_map:
                if msg:
                    notify_singlecell_status(
                        data={"profile_id": profile_id},
                        msg=msg,
                        action="error",
                        html_id="singlecell_info",
                    )
                    return HttpResponse(status=400, content=msg)

            else:
                file_names = list(file_name_map.keys())
                s3_checking_file_names = []
                # check DataFileCollection, if it is in datafilecollection and with same md5 hash, then it exists
                datafiles = DataFile().execute_query(
                    query_dict={
                        "profile_id": profile_id,
                        "deleted": get_not_deleted_flag(),
                        "file_name": {"$in": file_names},
                    }
                )
                datafile_hash_map = {
                    datafile["file_name"]: datafile["file_hash"]
                    for datafile in datafiles
                }

                # check if files are in DataFileCollection
                for file_name in file_names:
                    hash = datafile_hash_map.get(file_name, "")
                    if not file_name_map[file_name] or hash != file_name_map[file_name]:
                        s3_checking_file_names.append(file_name)

                if s3_checking_file_names:
                    if s3obj.check_for_s3_bucket(bucket_name):
                        # get filenames from manifest
                        # check for files
                        file_etags, _ = s3obj.check_s3_bucket_for_files(
                            bucket_name=bucket_name,
                            file_list=s3_checking_file_names,
                            just_return_etags=True,
                        )

                        # Non-dict errors might be returned from the
                        # `check_s3_bucket_for_files` function.
                        # These errors might relate to bucket missing
                        # or authentication issues so ensure that `file_etags
                        # is a dictionary
                        if not isinstance(file_etags, dict):
                            file_etags = {}

                        # Data files that have been uploaded before manifest
                        # was first uploaded for validation are checked at this point
                        mismatched, pending = verify_s3_checksums(
                            bucket_name,
                            {f: file_name_map[f] for f in s3_checking_file_names},
                            file_etags,
                        )

                        if mismatched:
                            mismatched_html = [
                                f'<strong>{x}</strong>' for x in mismatched
                            ]
                            msg = (
                                f'Checksum mismatch for files: {render_html_list(mismatched_html)}'
                                'Please correct the data file checksum in the manifest then, re-upload it.'
                            )
                            notify_singlecell_status(
                                data={"profile_id": profile_id},
                                msg=msg,
                                action="error",
                                html_id="singlecell_info",
                            )
                            return HttpResponse(status=400, content=msg)

                        # Data files that are not uploaded as yet or are still being hashed,
                        # will be checked at manifest submission time.
                        # Show warnings to the user if necessary indicating this.
                        warnings = []
                        missing_files = [
                            f for f in s3_checking_file_names if f not in file_etags
                        ]

                        if missing_files:
                            missing_files_html = [
                                f'<strong>{x}</strong>' for x in missing_files
                            ]
                            warnings.append(
                                f"Data files missing: {render_html_list(missing_files_html)}"
                                "To upload them, use the <strong>Data files</strong> button "
                                "for the relevant profile on the <strong>Work profiles</strong> page or "
                                "click the <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i> "
                                "file icon in the top navigation bar. "
                            )

                        if pending:
                            pending_html = [f'<strong>{x}</strong>' for x in pending]
                            warnings.append(
                                f'Data file checksums are still being calculated for: {render_html_list(pending_html)}'
                            )

                        if warnings:
                            notify_singlecell_status(
                                data={"profile_id": profile_id},
                                msg="<br>".join(warnings),
                                action="warning",
                                html_id="singlecell_info",
                            )
                            is_warning = True
                    else:
                        # bucket is missing, therefore create bucket and notify user to upload files
                        # msg='s3 bucket not found, creating it'
                        notify_singlecell_status(
                            data={"profile_id": profile_id},
                            msg='No data file storage was found for this profile, creating it now...',
                            action="info",
                            html_id="singlecell_info",
                        )
                        s3obj.make_s3_bucket(bucket_name=bucket_name)
                        msg = (
                            "No data files were found in COPO.<br>"
                            "To upload them, use the <strong>Data files</strong> button "
                            "for the relevant profile on the <strong>Work profiles</strong> page or "
                            "access the <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i> "
                            "file icon in the top navigation bar. "
                        )
                        is_warning = True
                        notify_singlecell_status(
                            data={"profile_id": profile_id},
                            msg=msg,
                            action="warning",
                            html_id="singlecell_info",
                        )
                        # return HttpResponse(status=400, content=msg)

            if not is_warning:
                notify_singlecell_status(
                    data={"profile_id": profile_id},
                    msg='Spreadsheet is valid. Please click <b>Finish</b> to complete the upload.',
                    action="success",
                    html_id="singlecell_info",
                )

            notify_singlecell_status(
                data={"profile_id": profile_id},
                msg="",
                action="close",
                html_id="upload_controls",
                checklist_id=checklist_id,
            )
            notify_singlecell_status(
                data={"profile_id": profile_id},
                msg="",
                action="make_valid",
                html_id="singlecell_info",
                checklist_id=checklist_id,
            )

            singlecell.collect()
            # return empty response for successful validation
            return HttpResponse(status=200, content="")
        else:
            error_msg = errors
            # return 200 for validation error to prevent frontend from showing duplicated error message on the error box
            return HttpResponse(status=400, content=error_msg)
    return HttpResponse(status=400, content=error_msg)


def is_image_file(filename):
    return any(filename.lower().endswith(ext) for ext in settings.IMAGE_FILE_EXTENSIONS)


@login_required
@web_page_access_checker
def save_singlecell_records(request, profile_id, schema_name):
    # create mongo sample objects from info parsed from manifest and saved to session variable
    singlecell_data = request.session.get("singlecell_data")
    filename_map = request.session.get("filename_map")
    # profile_id = request.session["profile_id"]
    profile = Profile().get_record(profile_id)
    # schema_name = profile.get("schema_name", "COPO_SINGLE_CELL")

    uid = str(request.user.id)
    username = request.user.username
    checklist_id = request.session["checklist_id"]
    schemas = Schemas().get_schema(
        schema_name=schema_name, schemas=dict(), target_id=checklist_id
    )
    identifier_map, _ = Schemas().get_key_map(schemas)
    submission_repository = {}
    submission_repository_df = Schemas().get_submission_repository(schema_name)
    submission_repository_component_map = submission_repository_df.to_dict('index')

    additional_columns_prefix_default_value = ADDITIONAL_COLUMNS_PREFIX_DEFAULT_VALUE
    additional_fields_default_value_map = {}
    for repository in list(submission_repository_df.columns.values):
        for prefix in list(additional_columns_prefix_default_value.keys()):
            additional_fields_default_value_map[f"{prefix}_{repository}"] = (
                additional_columns_prefix_default_value[prefix]
            )

    additional_fields_map = {}
    for component, repositories in submission_repository_component_map.items():
        submission_repository[component] = [
            repository for repository, value in repositories.items() if value
        ]
        additional_fields_map[component] = [
            f"{prefix}_{repository}"
            for repository, value in repositories.items()
            if value
            for prefix in list(additional_columns_prefix_default_value.keys())
        ]

    # additional_fields = list(additional_fields_default_value_map.keys())

    singlecell_record = dict()
    singlecell_record["components"] = dict()
    now = get_datetime()
    errors = []

    for component_name, component_schema in schemas.items():
        if len(singlecell_data.get(component_name, [])) > 1:
            component_data_df = pd.DataFrame(
                singlecell_data[component_name][1:],
                columns=singlecell_data[component_name][0],
            )

            new_column_name = {
                name: name.replace(" (optional)", "", -1)
                for name in component_data_df.columns.values.tolist()
            }
            component_data_df = component_data_df.rename(columns=new_column_name)
            new_column_name = {
                field["term_label"]: field["term_name"] for field in component_schema
            }
            component_data_df = component_data_df.rename(columns=new_column_name)
            singlecell_record["components"][component_name] = component_data_df

    if not singlecell_record['components']:
        return HttpResponse(status=400, content="Empty manifest")

    study_id = singlecell_record["components"]["study"].iloc[0]["study_id"]
    condition_for_singlecell_record = {"profile_id": profile_id, "study_id": study_id}

    # A study can only belong to one schema so, it is looked up in every
    # schema's records collection
    existing_record = SchemaRecords.find_record(condition_for_singlecell_record)

    if existing_record and existing_record["deleted"] != get_deleted_flag():
        if existing_record["schema_name"] != schema_name:
            return HttpResponse(
                status=400,
                content=f'Study already exists with different schema: {existing_record["schema_name"]}',
            )
        if existing_record["checklist_id"] != checklist_id:
            return HttpResponse(
                status=400,
                content=f'Study already exists with different checklist: {existing_record["checklist_id"]}',
            )

        # Carry over any existing rows that the schema
        # dictates that the upload must not drop.
        get_schema_class(
            schema_name, SchemaClassType.HANDLER
        )().carry_over_existing_rows(
            profile_id, schemas, existing_record, singlecell_record
        )

        global_repositories = set()
        for repositories in submission_repository.values():
            global_repositories.update(repositories)

        for component_name, existing_component_data in existing_record[
            "components"
        ].items():

            # additional_fields = additional_fields_map.get(component_name,[])
            component_data_df = singlecell_record["components"].get(
                component_name, pd.DataFrame()
            )
            existing_component_data_df = pd.DataFrame.from_records(
                existing_component_data
            )
            is_error = False
            if not existing_component_data_df.empty:
                identifier = identifier_map.get(component_name, "")
                if identifier:
                    repositories = submission_repository.get(component_name, [])
                    # if not repositories:
                    #    continue
                    for repository in repositories:
                        for prefix in list(
                            additional_columns_prefix_default_value.keys()
                        ):
                            if (
                                f"{prefix}_{repository}"
                                not in existing_component_data_df.columns
                            ):
                                existing_component_data_df[f"{prefix}_{repository}"] = (
                                    additional_columns_prefix_default_value[prefix]
                                )

                    # check if any of the existing record with accession number, if so, cannot delete
                    existing_component_data_cannnot_delete_df = (
                        existing_component_data_df.drop(
                            existing_component_data_df[
                                existing_component_data_df.apply(
                                    lambda row: all(
                                        row.get(f"accession_{repository}", "") == ""
                                        for repository in global_repositories
                                    ),
                                    axis=1,
                                )
                            ].index
                        )
                    )

                    # check if any of the existing record with status "processing", if so, cannot update
                    existing_component_data_cannnot_update_df = existing_component_data_df.drop(
                        existing_component_data_df[
                            # (existing_component_data_df["status"] != "processing")
                            existing_component_data_df.apply(
                                lambda row: all(
                                    row.get(f"status_{repository}", "") != "processing"
                                    for repository in repositories
                                ),
                                axis=1,
                            )
                        ].index
                    )

                    if not component_data_df.empty:
                        existing_component_data_cannnot_delete_df = (
                            existing_component_data_cannnot_delete_df.drop(
                                existing_component_data_cannnot_delete_df[
                                    existing_component_data_cannnot_delete_df[
                                        identifier
                                    ].isin(component_data_df[identifier])
                                ].index,
                            )
                        )
                    if not existing_component_data_cannnot_delete_df.empty:
                        errors.append(
                            component_name
                            + ": Cannot delete records with accession number : "
                            + existing_component_data_cannnot_delete_df[
                                identifier
                            ].to_string(index=False)
                        )
                        is_error = True
                    if not existing_component_data_cannnot_update_df.empty:
                        errors.append(
                            component_name
                            + ": Cannot update record with status \"processing\" : "
                            + existing_component_data_cannnot_update_df[
                                identifier
                            ].to_string(index=False)
                        )
                        is_error = True
                    if is_error:
                        continue

                    # if the data has been changed, set the status to pending
                    common_columns = list(
                        set(existing_component_data_df.columns)
                        & set(component_data_df.columns)
                    )

                    # probably it is uploaded from new manifest with new columns
                    if not component_data_df.empty and not (
                        set(component_data_df.columns) - set(common_columns)
                    ):
                        existing_component_common_columns_df = (
                            existing_component_data_df[common_columns]
                        )
                        existing_component_common_columns_df = (
                            existing_component_common_columns_df.sort_index(axis=1)
                        )
                        component_sorted_data_df = component_data_df.sort_index(axis=1)

                        for index, row in existing_component_data_df.iterrows():
                            if identifier not in component_sorted_data_df.columns:
                                break
                            if all(
                                row[f"status_{repository}"]
                                != additional_columns_prefix_default_value["status"]
                                for repository in repositories
                            ):
                                tmp_data = component_sorted_data_df.loc[
                                    component_sorted_data_df[identifier]
                                    == row[identifier]
                                ].sort_index(axis=1)
                                # The row is not in the new manifest upload
                                # so there is nothing to compare it with
                                if tmp_data.empty:
                                    continue

                                if (
                                    not tmp_data.iloc[0]
                                    .compare(
                                        existing_component_common_columns_df.loc[
                                            (
                                                existing_component_common_columns_df[
                                                    identifier
                                                ]
                                                == row[identifier]
                                            )
                                        ].iloc[0]
                                    )
                                    .empty
                                ):
                                    for repository in repositories:
                                        existing_component_data_df.loc[
                                            (
                                                existing_component_data_df[identifier]
                                                == row[identifier]
                                            ),
                                            f"status_{repository}",
                                        ] = additional_columns_prefix_default_value[
                                            "status"
                                        ]
                    else:
                        for repository in repositories:
                            existing_component_data_df[f"status_{repository}"] = (
                                additional_columns_prefix_default_value["status"]
                            )

                    component_additional_fields = list(
                        set(additional_fields_map.get(component_name, []))
                        & set(existing_component_data_df.columns)
                    )
                    # get the existing columns ended with _{repository}
                    component_additional_fields.extend(
                        [
                            col
                            for col in existing_component_data_df.columns
                            if any(
                                col.endswith(f"_{repository}")
                                for repository in global_repositories
                            )
                            and col not in component_additional_fields
                        ]
                    )
                    if (
                        component_additional_fields
                        and not component_data_df.empty
                        and identifier in component_data_df.columns
                    ):
                        existing_component_additional_fields_df = (
                            existing_component_data_df[
                                [identifier] + component_additional_fields
                            ]
                        )
                        singlecell_record["components"][component_name] = (
                            component_data_df.merge(
                                existing_component_additional_fields_df,
                                on=identifier,
                                how="left",
                            )
                        )

    if errors:
        return HttpResponse(status=400, content="\n" + "\n".join(errors))

    for component_name, component_data_df in singlecell_record["components"].items():
        for field in additional_fields_map.get(component_name, []):
            if field not in component_data_df.columns:
                component_data_df[field] = additional_fields_default_value_map[field]
            else:
                component_data_df[field] = (
                    component_data_df[field]
                    .astype(object)
                    .fillna(additional_fields_default_value_map[field])
                )

        # update status = "pending" for all submission repository
        for repository in submission_repository.get(component_name, []):
            component_data_df[f"status_{repository}"] = (
                additional_columns_prefix_default_value["status"]
            )

        singlecell_record["components"][component_name] = component_data_df.to_dict(
            orient="records"
        )

    singlecell_record["updated_by"] = uid
    singlecell_record["date_modified"] = now
    singlecell_record["deleted"] = get_not_deleted_flag()

    insert_record = {}
    insert_record["created_by"] = uid
    insert_record["date_created"] = now
    insert_record["profile_id"] = profile_id
    insert_record["study_id"] = study_id
    singlecell_record["checklist_id"] = checklist_id
    singlecell_record["schema_name"] = schema_name

    sub = dict()
    # sub["complete"] = "false"
    # sub["updated_by"] = uid
    # sub["deleted"] = get_not_deleted_flag()

    insert_sub = dict()
    insert_sub["date_created"] = now
    insert_sub["created_by"] = uid
    insert_sub["repository"] = "ena"
    insert_sub["accessions"] = dict()
    insert_sub["profile_id"] = profile_id
    insert_sub["date_modified"] = now

    sub = (
        Submission()
        .get_collection_handle()
        .find_one_and_update(
            {"profile_id": profile_id},
            {"$set": sub, "$setOnInsert": insert_sub},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
    )

    # how about the files?
    bucket_name = profile_id

    # create DataFileCollection / transfer records for every file in the filenames

    filenames = list(filename_map.keys())
    datafiles = cursor_to_list(
        DataFile()
        .get_collection_handle()
        .find({"profile_id": profile_id, "file_name": {"$in": filenames}})
    )

    duplicated_files = [
        datafile for datafile in datafiles if datafile.get("study_id", "") != study_id
    ]
    if duplicated_files:
        duplicated_files_html = [
            f"{datafile["file_name"]}: <strong>{datafile.get("study_id", "READ")}</strong>"
            for datafile in duplicated_files
        ]
        return HttpResponse(
            status=400,
            content="The following data files are already associated with a different study:<br>"
            f'{render_html_list(duplicated_files_html)}',
        )

    datafile_map = {datafile["file_location"]: datafile for datafile in datafiles}

    try:
        # Get the name of the folder that uploaded data files should
        # be saved to for a component
        upload_folder = get_upload_folder(schema_name)
    except UploadFolderNotSetError as e:
        logger.error(str(e))
        return HttpResponse(
            status=500,
            content=(
                'Your data files could not be saved because '
                'of a configuration problem. '
                'Please contact COPO for support.'
            ),
        )

    changed_datafile_list = []
    changed_datafile_image_list = []
    for filename in filenames:

        file_type = "image" if is_image_file(filename) else "RAW DATA FILE"
        file_location = get_local_upload_path(profile_id, upload_folder, filename)

        df = dict()
        df["profile_id"] = profile_id
        df["study_id"] = study_id
        df["file_name"] = filename
        df["name"] = filename
        df["file_location"] = file_location
        df["ecs_location"] = bucket_name + "/" + filename
        df["file_hash"] = filename_map.get(filename, "")
        df["type"] = file_type
        df["bucket_name"] = bucket_name
        df["deleted"] = get_not_deleted_flag()
        datafile = datafile_map.get(file_location, None)
        file_changed = True
        file_id = ""
        if datafile:
            file_id = str(datafile["_id"])
            if datafile["file_hash"] == df["file_hash"]:
                file_changed = False

        result = (
            DataFile()
            .get_collection_handle()
            .update_one({"file_location": file_location}, {"$set": df}, upsert=True)
        )
        if result.upserted_id:
            file_id = str(result.upserted_id)

        if file_changed:
            changed_datafile_list.append(file_id)
            if file_type == "image":
                changed_datafile_image_list.append(file_id)

    if changed_datafile_list:
        # remove the existing enafiletransfer as file hash changed.
        tx.remove_transfer_record(file_ids=changed_datafile_list, profile_id=profile_id)
        for f in changed_datafile_image_list:
            tx.make_transfer_record(
                file_id=str(f), submission_id=str(sub["_id"]), no_remote_location=True
            )  # remote_location=f"{profile_id}/{study_id}/"

    singlecell_record = (
        SchemaRecords(schema_name=schema_name)
        .get_collection_handle()
        .find_one_and_update(
            condition_for_singlecell_record,
            {"$set": singlecell_record, "$setOnInsert": insert_record},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
    )

    table_data = generate_singlecell_record(
        profile_id=profile_id, checklist_id=checklist_id, schema_name=schema_name
    )
    result = {"table_data": table_data, "component": "singlecell"}
    return JsonResponse(status=200, data=result)


@login_required
@web_page_access_checker
def copo_schema_component(request, ui_component, profile_id):
    # The page of a component made from a schema e.g. 'images_rembi', found
    # by the component's name so that no component needs its own app
    schema_name = (
        Component.objects.filter(name=ui_component.lower())
        .values_list('schema_name', flat=True)
        .first()
    )
    if not schema_name:
        raise Http404(f'No schema-based component is called {ui_component!r}')
    return render_schema_page(request, schema_name, profile_id, ui_component)


@login_required
@web_page_access_checker
def copo_singlecell(request, schema_name, profile_id, ui_component):
    # Older URL that gives the schema name. It is kept so that existing links work
    return render_schema_page(request, schema_name, profile_id, ui_component)


def render_schema_page(request, schema_name, profile_id, ui_component):
    request.session["profile_id"] = profile_id

    profile = Profile().get_record(profile_id)
    # schema_name = profile.get("schema_name", "COPO_SINGLE_CELL")
    singlecell_checklists = Schemas().get_checklists(
        schema_name=schema_name, checklist_id=""
    )
    profile_checklist_ids = (
        SchemaRecords(schema_name=schema_name)
        .get_collection_handle()
        .distinct(
            "checklist_id", {"profile_id": profile_id, "schema_name": schema_name}
        )
    )

    schema_handler = get_schema_class(schema_name, SchemaClassType.HANDLER)()
    checklists = []
    checklist_ids_by_filter = []
    if singlecell_checklists:
        # filter only checklists available for this profile
        schema = (
            Schemas()
            .get_collection_handle()
            .find_one({"name": schema_name}, {"checklists_filter": 1})
        )
        checklists_filter = schema.get("checklists_filter", [])
        if checklists_filter:
            checklists_filter_df = pd.DataFrame.from_records(checklists_filter)
            filter_columns = [
                col for col in checklists_filter_df.columns if col != "key"
            ]

            # The schema's handler gives the values to filter by
            # (e.g. one dict per batch of samples) and a checklist
            # is offered if it matches any of them
            def get_matches(filter_values):
                matches = pd.Series(True, index=checklists_filter_df.index)
                for col in filter_columns:
                    matches &= (pd.isna(checklists_filter_df[col])) | (
                        checklists_filter_df[col].astype(str).str.upper()
                        == str(filter_values.get(col, "")).upper()
                    )
                return matches

            matches_any = pd.Series(False, index=checklists_filter_df.index)
            for filter_values in schema_handler.get_checklist_filter_values(profile):
                matches = get_matches(filter_values)
                matches_any |= matches
                checklist_ids_by_filter.append(
                    (filter_values, list(checklists_filter_df.loc[matches, "key"]))
                )
            checklists_filter_df = checklists_filter_df[matches_any]
            singlecell_checklists_df = pd.DataFrame.from_dict(
                singlecell_checklists, orient="index"
            )
            singlecell_checklists_df = singlecell_checklists_df.reset_index()
            checklists_filter_df = checklists_filter_df.merge(
                singlecell_checklists_df, left_on="key", right_on="index", how="inner"
            )
            checklists_filter_df = checklists_filter_df.set_index("key")
            singlecell_checklists = checklists_filter_df.to_dict(orient="index")

        for key, item in singlecell_checklists.items():
            checklist = {
                "primary_id": key,
                "name": item.get("name", ""),
                "description": item.get("description", ""),
            }
            checklists.append(checklist)

    ui_component = ui_component.lower() if ui_component else "singlecell"

    # Description shown in the "Getting started" section of the page
    component_description = (
        Component.objects.filter(name=ui_component)
        .values_list('description', flat=True)
        .first()
    )

    return render(
        request,
        'copo/copo_single_cell.html',
        {
            'page_scripts': list(schema_handler.page_scripts),
            'requires_data_files': schema_handler.requires_data_files,
            # The schema's handler can add to the page (e.g. a dropdown menu
            # that chooses what a manifest is for)
            **schema_handler.get_page_context(profile, checklist_ids_by_filter),
            'profile_id': profile_id,
            'profile': profile,
            'schema_name': schema_name,
            'checklists': checklists,
            "profile_checklist_ids": profile_checklist_ids,
            "ui_component": ui_component,
            "component_description": component_description,
            "schema_url_prefix": f"/{settings.SCHEMA_SUBMISSION_URL_PREFIX}",
        },
    )


@login_required
@web_page_access_checker
def download_manifest(request, schema_name, profile_id, study_id, format="xlsx"):
    singlecell = (
        SchemaRecords(schema_name=schema_name)
        .get_collection_handle()
        .find_one({"profile_id": profile_id, "study_id": study_id})
    )
    if not singlecell:
        return HttpResponse(status=404, content="No record found")
    schemas = Schemas().get_collection_handle().find_one({"name": schema_name})
    bytesstring = BytesIO()
    get_schema_class(schema_name, SchemaClassType.HANDLER)().write_manifest(
        singlecell_schema=schemas,
        checklist_id=singlecell["checklist_id"],
        singlecell=singlecell,
        file_path=bytesstring,
        format=format,
        request=request,
    )
    if format == "xlsx":
        content_type = (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )
    elif format == "jsonld":
        content_type = "application/ld+json"
    response = HttpResponse(bytesstring.getvalue(), content_type=content_type)
    response['Content-Disposition'] = (
        f"attachment; filename={schema_name.lower()}_manifest_{study_id}.{format}"
    )
    return response


@login_required
@web_page_access_checker
def download_init_blank_manifest(request, schema_name, profile_id, checklist_id):
    schemas = Schemas().get_collection_handle().find_one({"name": schema_name})
    schema = Schemas().get_schema(
        schema_name=schema_name, schemas=schemas["schemas"], target_id=checklist_id
    )
    sample_schema = schema.get("sample", [])

    samples = Sample().execute_query(
        {
            "profile_id": profile_id,
            "deleted": get_not_deleted_flag(),
            "biosampleAccession": {"$exists": "true"},
        }
    )

    # Get the schema handler class and sample field key based on the schema name
    schema_handler = get_schema_class(schema_name, SchemaClassType.HANDLER)()
    sample_name_field = schema_handler.get_sample_name_field(schema)

    sample_component = []
    for sample in samples:
        sample_dict = {
            field['term_name']: sample.get(field['term_name'], '')
            for field in sample_schema
        }
        sample_dict[sample_name_field] = sample.get('name', '')
        sample_component.append(sample_dict)

    singlecell = {"components": {"sample": sample_component}}
    bytesstring = BytesIO()

    # Generate the manifest using the appropriate schema handler
    schema_handler.write_manifest(
        singlecell_schema=schemas,
        profile_id=profile_id,
        checklist_id=checklist_id,
        singlecell=singlecell,
        file_path=bytesstring,
        # An EDP profile's manifest is for the batch of samples chosen on the page
        request=request,
    )
    response = HttpResponse(
        bytesstring.getvalue(),
        content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    response['Content-Disposition'] = (
        f"attachment; filename={schema_name.lower()}_manifest_{checklist_id}.xlsx"
    )
    return response


def display_term(request, schema_name, term):
    """
    Display the term information.
    This is a placeholder function for displaying term information.
    """
    # In a real application, you would retrieve the term details from a database or an API
    # Here we just return a simple message for demonstration purposes

    singlecell_schemas = (
        Schemas().get_collection_handle().find_one({"name": schema_name})
    )
    if not singlecell_schemas:
        return HttpResponse(status=404, content="Schema not found")
    schemas = singlecell_schemas.get("schemas", {})
    components = singlecell_schemas.get("components", [])
    allowed_values = singlecell_schemas.get("enums", {})

    for component_key, fields in schemas.items():
        if component_key == term:
            component = components.get(component_key, {})
            component["key"] = component_key
            return render(
                request,
                'copo/schema_component.html',
                {'terms': fields, 'schema_name': schema_name, "component": component},
            )
        else:
            for field in fields:
                uri = ""
                if field["term_name"] == term:
                    options = []
                    if field["term_type"] == "enum":
                        options = allowed_values.get(field["term_name"], [])
                    if field["term_type"] == "ontology":
                        options.append(
                            f"This is an ontology term. Please refer to {field['term_reference']} for more information."
                        )
                    elif field["namespace_prefix"] != 'ei':
                        uri = field.get("term_reference", "")
                    if not uri or not isinstance(uri, str):
                        uri = request.build_absolute_uri(
                            reverse(
                                "copo_schema_submission:display_term",
                                args=[schema_name, field["term_name"]],
                            )
                        )
                    return render(
                        request,
                        'copo/schema_term.html',
                        {
                            'options': options,
                            'term': field,
                            'uri': uri,
                            'component_key': component_key,
                        },
                    )

    return HttpResponse(status=404, content="Term not found")
