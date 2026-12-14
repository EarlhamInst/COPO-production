import glob
import os
import re
import subprocess
from html import escape
from os.path import join
from pathlib import Path

import pandas as pd
import requests
from bson import ObjectId
from django.conf import settings
from django_tools.middlewares import threadlocal as ThreadLocal
from pymongo import ReturnDocument

import common.ena_utils.FileTransferUtils as tx
from common.dal.copo_da import DataFile, EnaFileTransfer
from common.dal.mongo_util import cursor_to_list
from common.dal.submission_da import Submission
from common.ena_utils import generic_helper as ghlper
from common.ena_utils.ena_helper import EnaSubmissionHelper
from common.ena_utils.ena_requests import WEBIN_CLI_PASSWORD_OPTION, webin_cli_env
from common.ena_utils.EnaUtils import query_ena_file_processing_status_by_project
from common.lookup.lookup import ENA_CLI
from common.s3.s3Connection import S3Connection as s3
from common.schemas.utils.data_utils import render_html_list
from common.utils import html_tags_utils as htags
from common.utils.helpers import (
    FILE_COMPRESSION_SIGNATURES,
    get_datetime,
    get_deleted_flag,
    get_env,
    get_file_header,
    get_not_deleted_flag,
)
from common.utils.logger import Logger
from common.validators.ena_validators.validation_messages import MESSAGES

from .assembly_utils import (
    ASSEMBLY_FIELD_EXT_MAP,
    ASSEMBLY_FILE_FIELDS,
)
from .da import Assembly

l = Logger()
# other types of assemblies (not individualss or cultured isolates):
# Metagenome Assembly - Primary Metagenome Assemblies: the diff is the types of samples, an additional virtual sample
# needs to be registered, the rest of the submission is the same. Assembly type is  ‘primary metagenome’
# Metagenome Assembly - Binned Metagenome Assemblies: as above, Assembly type is ‘binned metagenome’
# Metagenome Assembly - A Metagenome-Assembled Genome (MAG): as above, Assembly type is ‘Metagenome-Assembled Genome
# (MAG)’
# Environmental Single-Cell Amplified Genomes: as above, Assembly type is  ‘Environmental Single-Cell Amplified Genome
# (SAG)’
# Transcriptome Assemblies: here the webin-cli command is different as -context transcriptome (instead of genome),
# assembly type is ‘isolate’, there are no fields [coverage, mingaplength, moleculetype] in the manifest, and the only
# file types allowed are FASTA and Flatfile
# Metatranscriptome Assemblies: as transcriptome assembly


pass_word = get_env('WEBIN_USER_PASSWORD')
user_token = get_env('WEBIN_USER').split("@")[0]
ena_service = get_env('ENA_SERVICE')
PORTAL_SEARCH_URL = get_env('ENA_PORTAL_SEARCH_URL')

"""
def upload_assembly_files(files):
    assembly_path = Path(settings.MEDIA_ROOT) / "ena_assembly_files"
    request = ThreadLocal.get_current_request()
    profile_id = request.session["profile_id"]
    these_assemblies = assembly_path / profile_id
    if os.path.isdir(these_assemblies):
        #todo maybe remove this depending on the decision if keeping the reports and about multiple assemblies per project
        rmtree(these_assemblies)
    these_assemblies.mkdir(parents=True)

    write_path = Path(these_assemblies)
    for f in files:
        file = files[f]

        file_path = Path(settings.MEDIA_ROOT) / "ena_assembly_files" / profile_id / file.name
        with default_storage.open(file_path, 'wb+') as destination:
            for chunk in file.chunks():
                destination.write(chunk)

        filename = os.path.splitext(file.name)[0].upper()

    # save to session
    request = ThreadLocal.get_current_request()
    output = "done"
    return output
"""


def validate_assembly(form, profile_id, assembly_id):
    # check assemblyname unique
    form["assemblyname"] = '_'.join(form["assemblyname"].split())
    conditions = {"assemblyname": form["assemblyname"]}
    if assembly_id:
        conditions["_id"] = {"$ne": ObjectId(assembly_id)}
    ass = Assembly(profile_id=profile_id).execute_query(conditions)

    if len(ass) > 0:
        msg = "AssemblyName " + form["assemblyname"] + " already exists "
        return {"error": msg}

    s3obj = s3()
    dt = get_datetime()
    # request = ThreadLocal.get_current_request()
    bucket_name = profile_id
    these_assemblies = join(settings.MEDIA_ROOT, "ena_assembly_files", profile_id)
    Path(these_assemblies).mkdir(parents=True, exist_ok=True)
    # these_assemblies_url_path = f"{settings.MEDIA_URL}ena_assembly_files/{profile_id}"
    # manifest_content =""
    file_ids = []

    sub = (
        Submission()
        .get_collection_handle()
        .find_one(
            {
                "profile_id": profile_id,
                "repository": "ena",
                "deleted": get_not_deleted_flag(),
            }
        )
    )

    if not sub:
        sub = dict()
        sub["date_created"] = dt
        sub["date_modified"] = dt
        sub["repository"] = "ena"
        sub["accessions"] = dict()
        sub["profile_id"] = profile_id
        sub["deleted"] = get_not_deleted_flag()
        sub_id = Submission().get_collection_handle().insert_one(sub).inserted_id
    else:
        sub_id = sub["_id"]

    files = []
    for field in ASSEMBLY_FILE_FIELDS:
        if not form[field]:
            continue

        # Check if the file has a valid extension for the given field
        valid_exts = ASSEMBLY_FIELD_EXT_MAP.get(field, [])
        valid_values = '<ul>' + ''.join(f'<li>{v}</li>' for v in valid_exts) + '</ul>'
        if not any(form[field].endswith(ext) for ext in valid_exts):
            error_message = MESSAGES['invalid_file_extension'].format(
                file_name=form[field], valid_exts=valid_values
            )
            return {"error": error_message}

        # Check for duplicate files
        if form[field] in files:
            error_message = MESSAGES['duplicate_file_error'].format(
                file_name=form[field]
            )
            return {"error": error_message}
        files.append(form[field])

    if not files:
        return {"error": "At least one assembly file is required"}

    # Data files cannot be fetched for a submission if no S3 bucket exists
    if not s3obj.check_for_s3_bucket(bucket_name):
        return {
            'error': 'Files not found. Please upload the data files to COPO and try again'
        }

    s3_file_etags, _ = s3obj.check_s3_bucket_for_files(
        bucket_name=bucket_name, file_list=files
    )

    # Check for data files
    if not s3_file_etags:
        return {
            'error': 'Files not found. Please upload the data files to COPO and try again'
        }

    # Check if the contents of the data file match the file compression it claims to be
    for f_name in files:
        expected = next(
            (
                m
                for ext, m in FILE_COMPRESSION_SIGNATURES.items()
                if f_name.endswith(ext)
            ),
            None,
        )

        if expected and not get_file_header(s3obj, bucket_name, f_name).startswith(
            expected
        ):
            file_ext = Path(f_name).suffix
            return {
                'error': MESSAGES['invalid_compressed_file'].format(
                    file_name=f_name, file_extension=file_ext
                )
            }

    # Check if any of the files is already being used in another submission
    files = [form[field] for field in ASSEMBLY_FILE_FIELDS if form[field]]
    datafiles = DataFile().get_all_records_columns(
        filter_by={
            "profile_id": profile_id,
            "file_name": {"$in": files},
            "deleted": {"$ne": get_deleted_flag()},
        }
    )
    existing_datafile_map = {f["file_name"]: f for f in datafiles}
    existing_assemblies = Assembly().get_all_records_columns(
        filter_by={"profile_id": profile_id, "deleted": {"$ne": get_deleted_flag()}}
    )
    existing_assemblies_map = {}
    for existing_assembly in existing_assemblies:
        for file_id in existing_assembly["files"]:
            existing_assemblies_map[file_id] = existing_assembly

    for field in ASSEMBLY_FILE_FIELDS:
        f_name = form[field]
        if not f_name:
            continue

        file_location = join(these_assemblies, f_name)
        existing_file = existing_datafile_map.get(f_name, None)
        if existing_file:
            if existing_file["file_location"] == file_location:
                existing_assembly = existing_assemblies_map.get(
                    str(existing_file["_id"]), None
                )
                if existing_assembly and (
                    assembly_id
                    and str(existing_assembly["_id"]) != assembly_id
                    or not assembly_id
                ):
                    f_name_html = [f'<strong>{escape(f_name)}</strong>']
                    return {
                        "error": (
                            f'The following data files have already been used in another assembly submission: '
                            f'{render_html_list(f_name_html)}'
                            + 'Please use different file names.'
                        )
                    }
                if existing_file["s3_etag"] == s3_file_etags[f_name]:
                    # Reuse the record and make sure that a local copy of the data file is
                    # (re)downloaded if the Celery housekeeping task has
                    # already archived or deleted the file.
                    tx.make_transfer_record(
                        file_id=str(existing_file['_id']),
                        submission_id=str(sub_id),
                        no_remote_location=True,
                    )
                    file_ids.append(str(existing_file["_id"]))
                    continue
            else:
                f_name_html = [f'<strong>{escape(f_name)}</strong>']
                return {
                    "error": (
                        f'The following data files have already been used in another read, assembly or sequence annotation submission: '
                        f'{render_html_list(f_name_html)}'
                        + 'Please use different file names.'
                    )
                }

        df = dict()
        df["file_name"] = f_name
        df["ecs_location"] = bucket_name + "/" + f_name
        df["bucket_name"] = bucket_name
        df["file_location"] = file_location
        df["name"] = f_name
        df["file_id"] = "NA"
        df["s3_etag"] = s3_file_etags[f_name]
        df["file_hash"] = ""
        df["deleted"] = get_not_deleted_flag()
        df["date_created"] = dt
        df["type"] = field
        df["profile_id"] = profile_id
        inserted = (
            DataFile()
            .get_collection_handle()
            .find_one_and_update(
                {"file_location": file_location},
                {"$set": df},
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )
        )
        tx.make_transfer_record(
            file_id=str(inserted["_id"]),
            submission_id=str(sub_id),
            no_remote_location=True,
        )
        file_ids.append(str(inserted["_id"]))

    form["files"] = file_ids
    form["profile_id"] = profile_id
    # Convert list to comma separated string if "run_ref" is a list
    form["run_ref"] = (
        ",".join(form.get("run_ref", []))
        if isinstance(form.get("run_ref", None), list)
        else ""
    )
    assembly_rec = Assembly().save_record(auto_fields={}, **form, target_id=assembly_id)
    table_data = htags.generate_table_records(
        profile_id=profile_id,
        da_object=Assembly(profile_id=profile_id),
        additional_columns=generate_additional_columns(profile_id),
    )

    if not assembly_id or not assembly_rec["accession"]:
        result = Submission().make_assembly_submission_uploading(
            sub_id, [str(assembly_rec["_id"])]
        )
        if result["status"] == "error":
            return {
                "success": "Assembly has been saved but not scheduled to submit as the submission is already in progress. <b>Please submit it later</b>",
                "table_data": table_data,
                "component": "assembly",
            }
        else:
            return {
                "success": "Assembly submission has been scheduled!",
                "table_data": table_data,
                "component": "assembly",
            }
    else:
        return {
            "success": "Assembly has been updated but no submission",
            "table_data": table_data,
            "component": "assembly",
        }


def _submit_assembly(file_path, profile_id, submission_type):
    test = ""
    if "dev" in ena_service:
        test = " -test "
    webin_cmd = f"java -Xmx6144m -jar {ENA_CLI} -username {user_token} {WEBIN_CLI_PASSWORD_OPTION} {test} -context {submission_type} -manifest {str(file_path)} -submit -ascp"
    Logger().debug(msg=webin_cmd)
    # print(webin_cmd)
    # try/except as it turns out this can fail even if validate is successfull
    try:
        Logger().log(msg="submitting assembly")
        ghlper.notify_assembly_status(
            data={"profile_id": profile_id},
            msg="Submitting Assembly",
            action="info",
            html_id="assembly_info",
        )
        output = subprocess.check_output(
            webin_cmd,
            stderr=subprocess.STDOUT,
            shell=True,
            env=webin_cli_env(pass_word),
        )
        output = output.decode("ascii")
        return_code = 0
    except subprocess.CalledProcessError as cpe:
        return_code = cpe.returncode
        output = cpe.stdout
        output = output.decode("ascii") + " ERROR return code " + str(cpe.returncode)
    Logger().debug(msg=output)

    # todo delete files after successfull submission
    # todo decide if keeping manifest.txt and store accession in assembly objec too
    return return_code, output


def update_assembly_submission_pending():
    subs = Submission().get_assembly_file_uploading()
    all_uploaded_sub_ids = []
    for sub in subs:
        all_file_uploaded = True
        remaining_assemblies = 0

        for assembly_id in sub["assemblies"]:
            assembly = Assembly().get_record(assembly_id)
            if not assembly:
                Submission().update_assembly_submission(
                    sub_id=str(sub["_id"]), assembly_id=assembly_id
                )
                continue

            ena_files = cursor_to_list(
                EnaFileTransfer()
                .get_collection_handle()
                .find(
                    {
                        "profile_id": sub["profile_id"],
                        "file_id": {"$in": assembly["files"]},
                    }
                )
            )

            # A failed transfer will never become available locally so terminate the submission of
            # the assembly instead of allowing the webin-cli to be executed without the file.
            failed_files = [
                ena_file
                for ena_file in ena_files
                if tx.get_transfer_status(ena_file) == tx.TransferStatus.FAILED
            ]

            if failed_files:
                file_names_html = [
                    f"<strong>{escape(os.path.basename(f['local_path']))}</strong>"
                    for f in failed_files
                ]
                error = (
                    "The following data files could not be retrieved from COPO's file storage area: "
                    f'{render_html_list(file_names_html)}'
                    'Please upload them to COPO again and resubmit the assembly.'
                )

                Logger().error(
                    f'Assembly {assembly_id} not submitted, file transfer failed: '
                    + ', '.join(
                        f"{f['local_path']} ({f.get('failure_reason', '')})"
                        for f in failed_files
                    )
                )
                Assembly().update_assembly_error(assembly_ids=[assembly_id], msg=error)
                ghlper.notify_assembly_status(
                    data={'profile_id': sub['profile_id']},
                    msg=error,
                    action='error',
                    html_id='assembly_info',
                )
                Submission().update_assembly_submission(
                    sub_id=str(sub['_id']), assembly_id=assembly_id
                )
                continue

            remaining_assemblies += 1
            if any(
                tx.get_transfer_status(ena_file) < tx.TransferStatus.DOWNLOADED_TO_LOCAL
                for ena_file in ena_files
            ):
                all_file_uploaded = False

        # If every assembly was removed, update_assembly_submission has already marked
        # the submission complete, so don't move it to pending.
        if all_file_uploaded and remaining_assemblies:
            all_uploaded_sub_ids.append(sub["_id"])

    if all_uploaded_sub_ids:
        Submission().update_assembly_submission_pending(all_uploaded_sub_ids)


def process_assembly_pending_submission():
    # submit images
    submissions = Submission().get_assembly_pending_submission()
    # sub_ids = []
    if not submissions:
        return
    ena_fields = []
    for x in Assembly().get_schema().get("schema_dict"):
        if x.get("ena_assembly_submisison", False):
            ena_fields.append(x["id"].split(".")[-1])

    for sub in submissions:
        ghlper.notify_assembly_status(
            data={"profile_id": sub["profile_id"]},
            msg="Assembly submitting...",
            action="info",
            html_id="assembly_info",
        )
        these_assemblies = join(
            settings.MEDIA_ROOT, "ena_assembly_files", sub["profile_id"]
        )
        these_assemblies_url_path = (
            f"{settings.MEDIA_URL}ena_assembly_files/{sub['profile_id']}"
        )

        enaSubmissionHelper = EnaSubmissionHelper(
            profile_id=sub["profile_id"], submission_id=str(sub["_id"])
        )

        for assembly_id in sub["assemblies"]:
            assembly = Assembly().get_record(assembly_id)
            if not assembly:
                l.log("Assembly not found " + assembly_id)
                message = " Assembly not found " + assembly_id
                ghlper.notify_assembly_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=message,
                    action="error",
                    html_id="assembly_info",
                )
                Submission().update_assembly_submission(
                    sub_id=str(sub["_id"]), assembly_id=assembly_id
                )
                continue

            manifest_content = ""

            for field in ena_fields:
                value = assembly.get(field, None)
                if value:
                    if field in ASSEMBLY_FILE_FIELDS:
                        manifest_content += (
                            field.upper() + "\t" + join(these_assemblies, value) + "\n"
                        )
                    else:
                        manifest_content += field.upper() + "\t" + str(value) + "\n"

            manifest_path = join(these_assemblies, "manifest.txt")
            with open(manifest_path, "w") as destination:
                destination.write(manifest_content)

            # verify submission
            Logger().log(msg='validating assembly submission')
            ghlper.notify_assembly_status(
                data={"profile_id": sub["profile_id"]},
                msg="Validating Assembly Submission",
                action="info",
                html_id="assembly_info",
            )

            submission_type = assembly.get("submission_type", "genome")
            return_code, output = enaSubmissionHelper.validate_assembly(
                file_path=manifest_path, submission_type=submission_type
            )

            """
            test = ""
            if "dev" in ena_service:
                test = " -test "
            #cli_path = "tools/reposit/ena_cli/webin-cli.jar"
           
            webin_cmd = f"java -Xmx6144m -jar {ENA_CLI} -username {user_token} -password '{pass_word}' {test} -context {submission_type} -manifest {str(manifest_path)} -validate -ascp"
            Logger().debug(msg=webin_cmd)
            #print(webin_cmd)
            try:
                output = subprocess.check_output(webin_cmd, stderr=subprocess.STDOUT, shell=True)
                Logger().debug(output)
                output = output.decode("ascii")
                return_code = 0
            except subprocess.CalledProcessError as cpe:
                return_code = cpe.returncode
                output = cpe.stdout
                output = output.decode("ascii") + " ERROR return code " + str(return_code)
            """
            Submission().update_assembly_submission(
                sub_id=str(sub["_id"]), assembly_id=assembly_id
            )
            Logger().debug(msg=output)
            # print(output)
            # todo decide if keeping or deleting these files
            # report is being stored in webin-cli.report and manifest.txt.report so we can get errors there
            if return_code == 0:
                Logger().log(msg="submitting assembly")
                ghlper.notify_assembly_status(
                    data={"profile_id": sub["profile_id"]},
                    msg="Submitting Assembly",
                    action="info",
                    html_id="assembly_info",
                )
                return_code, output = enaSubmissionHelper.submit_assembly(
                    file_path=str(manifest_path), submission_type=submission_type
                )
                if return_code != 0:
                    # handle possibility submission is not successfull
                    # this may happen for instance if the same assembly has already been submitted, which would not get caught
                    # by the validation step
                    return {"error": output}
                accession = re.search(r"ERZ\d*\w", output).group(0).strip()
                Assembly().add_accession(id=assembly_id, accession=accession)
                Submission().add_assembly_accession(
                    sub["_id"],
                    accession,
                    "webin-genome-" + assembly["assemblyname"],
                    assembly_id,
                )

                table_data = htags.generate_table_records(
                    profile_id=sub["profile_id"],
                    da_object=Assembly(profile_id=sub["profile_id"]),
                    additional_columns=generate_additional_columns(sub["profile_id"]),
                )
                ghlper.notify_assembly_status(
                    data={
                        "profile_id": sub["profile_id"],
                        "table_data": table_data,
                        "component": "assembly",
                    },
                    msg="Assembly has been submitted",
                    action="info",
                    html_id="assembly_info",
                )
            else:
                error = output
                if return_code == 2:
                    with open(
                        join(these_assemblies, "manifest.txt.report")
                    ) as report_file:
                        error = output + " " + report_file.read()
                elif return_code == 3:
                    directories = sorted(
                        glob.glob(
                            f"{settings.MEDIA_ROOT}/ena_assembly_files/{sub['profile_id']}/{submission_type}/*"
                        ),
                        key=os.path.getmtime,
                    )
                    with open(
                        f"{directories[-1]}/validate/webin-cli.report"
                    ) as report_file:
                        error = output + " " + report_file.read()
                    for file in os.scandir(f"{directories[-1]}/validate"):
                        if file.name != "webin-cli.report":
                            with open(file) as report_file:
                                error = (
                                    error
                                    + f'<br/><a href="{these_assemblies_url_path}/{submission_type}/{os.path.basename(directories[-1])}/validate/{file.name}">{file.name}</a>'
                                )
                Assembly().update_assembly_error(assembly_ids=[assembly_id], msg=error)
                ghlper.notify_assembly_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=error,
                    action="error",
                    html_id="assembly_info",
                )


def submit_assembly(profile_id, target_ids=list(), target_id=str()):
    sub_id = None
    if profile_id:
        submissions = Submission().get_all_records_columns(
            filter_by={
                "profile_id": profile_id,
                "repository": "ena",
                "deleted": get_not_deleted_flag(),
            }
        )
        if submissions and len(submissions) > 0:
            sub_id = str(submissions[0]["_id"])
            if not target_ids:
                target_ids = list()
            if target_id:
                target_ids.append(target_id)
            target_obj_ids = [ObjectId(x) for x in target_ids]
            count = (
                Assembly()
                .get_collection_handle()
                .count_documents(
                    {
                        "profile_id": profile_id,
                        "accession": "",
                        "_id": {"$in": target_obj_ids},
                    }
                )
            )
            if count < len(target_ids):
                return dict(
                    status='error',
                    message="One or more assemblies have been submitted! They cannot be resubmitted.",
                )

            if target_ids:
                return Submission().make_assembly_submission_uploading(
                    sub_id, target_ids
                )

    return dict(
        status='error',
        message="System error. Assembly submission has not been scheduled! Please contact system administrator.",
    )


def generate_additional_columns(profile_id):
    result = []
    submissions = Submission().get_records_by_field("profile_id", profile_id)

    ena_files = (
        Assembly()
        .get_collection_handle()
        .aggregate(
            [
                {
                    "$match": {
                        "profile_id": profile_id,
                        "accession": {"$exists": True},
                        "accession": {"$ne": ""},
                    }
                },
                {"$unwind": "$files"},
                {
                    "$lookup": {
                        "from": 'EnaFileTransferCollection',
                        "localField": "files",
                        "foreignField": "file_id",
                        "as": "enaFileTransfer",
                    }
                },
                {
                    "$unwind": {
                        'path': '$enaFileTransfer',
                        "preserveNullAndEmptyArrays": True,
                    }
                },
                {
                    "$project": {
                        "accession": 1,
                        "ecs_location": "$enaFileTransfer.ecs_location",
                        "status": "$enaFileTransfer.status",
                    }
                },
            ]
        )
    )
    ena_filesMap = {
        ena_file["accession"]: ena_file.get("ecs_location", "")
        for ena_file in list(ena_files)
    }

    if submissions and len(submissions) > 0:
        project_accessions = submissions[0].get("accessions", []).get("project", [])
        if project_accessions:
            assembly_accessions = (
                submissions[0].get("accessions", []).get("assembly", [])
            )
            if assembly_accessions:
                assession_map = query_ena_file_processing_status_by_project(
                    project_accessions[0].get("accession"), "SEQUENCE_ASSEMBLY"
                )
                result = [
                    {
                        "_id": ObjectId(accession_obj["assembly_id"]),
                        "ena_file_processing_status": assession_map.get(
                            accession_obj["accession"], ""
                        ),
                    }
                    for accession_obj in assembly_accessions
                    if accession_obj.get("accession", "")
                ]
                ecs_locations_with_file_archived = [
                    ena_filesMap[accession_obj["accession"]]
                    for accession_obj in assembly_accessions
                    if accession_obj.get("accession", "")
                    and "File archived"
                    in assession_map.get(accession_obj["accession"], "")
                ]
                EnaFileTransfer().complete_remote_transfer_status_by_ecs_path(
                    ecs_locations=ecs_locations_with_file_archived
                )

    return pd.DataFrame.from_dict(result)
