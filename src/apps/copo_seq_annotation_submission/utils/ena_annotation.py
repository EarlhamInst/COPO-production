import re
import shutil
import xml.etree.ElementTree as ET
from html import escape
from os.path import join
from pathlib import Path

import pandas as pd
import requests
from bson import ObjectId
from django.conf import settings
from django_tools.middlewares import threadlocal as ThreadLocal
from pymongo import ReturnDocument

import common.repositories.ena.upload.file_transfer as tx
from common.dal.copo_da import DataFile, EnaFileTransfer
from common.dal.submission_da import Submission
from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import receipts as ena_receipts
from common.repositories.ena import webin_requests as ena_requests
from common.repositories.ena.annotation_files import (
    SEQUENCE_ANNOTATION_TYPES_MAP,
)
from common.repositories.ena.reports import (
    get_analysis_files_status_by_project,
    account_login,
)
from common.repositories.ena.submission import EnaSubmissionHelper
from common.repositories.ena.validation_messages import MESSAGES
from common.repositories.ena.webin_cli import submit_decoupled_annotation_with_webin_cli
from common.s3.s3_connection import S3Connection as s3
from common.schemas.utils.data_utils import render_html_list
from common.utils import html_tags_utils as htags
from common.utils.helpers import (
    get_datetime,
    get_deleted_flag,
    get_env,
    get_file_header,
    get_gff3_errors,
    get_not_deleted_flag,
    matches_expected_file_signature,
)
from common.utils.logger import logger
from common.utils.notifications import notify_annotation_status
from src.apps.copo_read_submission.utils.ena_read_submission import EnaReads

from .da import SequenceAnnotation

pass_word = get_env('WEBIN_USER_PASSWORD')
user_token = get_env('WEBIN_USER').split("@")[0]
ena_v2_service_async = get_env("ENA_V2_SERVICE_ASYNC")


def validate_annotation(form_data, formset, profile_id, seq_annotation_id=None):
    request = ThreadLocal.get_current_request()
    bucket_name = profile_id

    form_data["profile_id"] = profile_id
    form_data['annotation_type'] = (
        form_data.get('annotation_type') or 'sequence_annotation'
    )
    annotation_type = form_data['annotation_type']

    s3obj = s3()
    dt = get_datetime()
    files = []
    file_ids = []
    file_types = {}
    files_type_list = []

    # Prevent users from editing submitted sequence annotations because ENA rejects
    # submission with the same annotation name
    if seq_annotation_id and annotation_type == 'decoupled_annotation':
        existing = SequenceAnnotation().get_record(seq_annotation_id)
        if existing and existing.get('accession'):
            return {
                'error': 'This annotation has already been submitted to ENA and cannot be changed'
            }

    for f in formset:
        formset_data = f.cleaned_data
        f_name = formset_data.get("file", "").strip()
        if f_name:
            if f_name not in files:
                type = formset_data.get("type", "")
                #                if type == "gff":
                #                    if not f_name.endswith(".gff"):
                #                        return {"error": f'File {f_name} should be ended with .gff'}
                files.append(f_name)
                files_type_list.append(type)
                file_types[f_name] = type
            else:
                error_message = MESSAGES['duplicate_file_error'].format(
                    file_name=f_name
                )
                return {"error": error_message}

    if len(files) == 0:
        return {"error": 'At least one annotation file is required'}

    # Decoupled annotation types accept only one GFF3 data file
    if annotation_type == 'decoupled_annotation' and len(files) != 1:
        return {'error': 'A decoupled annotation must have exactly one GFF3 file'}

    if s3obj.check_for_s3_bucket(bucket_name):
        # get filenames from manifest

        s3_file_etags, _ = s3obj.check_s3_bucket_for_files(
            bucket_name=bucket_name, file_list=files
        )
        # check for files
        if not s3_file_etags:
            # error message has been sent to frontend by check_s3_bucket_for_files so return so prevent ena.collect() from running
            return {
                "error": 'Files not found. Please upload the data files to COPO and try again'
            }

        # Check if the data file is a gzip file for Decoupled annotation types
        if annotation_type == 'decoupled_annotation':
            f_name = files[0]
            header = get_file_header(s3obj, bucket_name, f_name)
            if not matches_expected_file_signature(f_name, header):
                return {
                    'error': MESSAGES['invalid_compressed_file'].format(
                        file_name=f_name, file_extension=Path(f_name).suffix
                    )
                }

            # Catch the most common GFF3 problems before Webin-CLI does (start of the file only)
            gff3_errors = get_gff3_errors(s3obj, bucket_name, f_name)
            if gff3_errors:
                return {
                    'error': f'<strong>{f_name}</strong> is not a valid GFF3 file:<br>'
                    + '<br>'.join(gff3_errors)
                }
    else:
        # bucket is missing, therefore create bucket and notify user to upload files
        # msg = "s3 bucket not found, creating it"
        notify_annotation_status(
            data={"profile_id": profile_id},
            msg="No data file storage was found for this profile, creating it now...",
            action="info",
            html_id="annotation_info",
        )

        s3obj.make_s3_bucket(bucket_name=bucket_name)
        msg = (
            "No data files were found in COPO.<br>"
            "To upload them, use the <strong>Data files</strong> button "
            "for the relevant profile on the <strong>Work profiles</strong> page or "
            "click the <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i> "
            "file icon in the top navigation bar."
        )
        notify_annotation_status(
            data={"profile_id": profile_id},
            msg=msg,
            action="info",
            html_id="annotation_info",
        )
        return {"error": msg}

    sub = (
        Submission()
        .get_collection_handle()
        .find_one(
            {
                "profile_id": profile_id,
                "repository": "ena",
                "deleted": {"$ne": get_deleted_flag()},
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

    existing_datafile_map = {}
    datafiles = DataFile().get_all_records_columns(
        filter_by={
            "profile_id": profile_id,
            "file_name": {"$in": files},
            "deleted": {"$ne": get_deleted_flag()},
        }
    )
    existing_datafile_map = {f["file_name"]: f for f in datafiles}
    existing_annotations = SequenceAnnotation().get_all_records_columns(
        filter_by={
            "profile_id": profile_id,
            "filenames": {"$in": files},
            "deleted": {"$ne": get_deleted_flag()},
        }
    )
    existing_annotation_map = {}
    for f in existing_annotations:
        for f_name in f["filenames"]:
            existing_annotation_map[f_name] = f

    for f_name in files:
        file_location = join(
            settings.LOCAL_UPLOAD_PATH, profile_id, "seq_annotation", f_name
        )

        existing_file = existing_datafile_map.get(f_name, None)
        if existing_file:
            if existing_file["file_location"] == file_location:
                existing_annotation = existing_annotation_map.get(f_name, None)
                if existing_annotation and (
                    seq_annotation_id
                    and existing_annotation["_id"] != ObjectId(seq_annotation_id)
                    or not seq_annotation_id
                ):
                    f_name_html = [f'<strong>{escape(f_name)}</strong>']
                    return {
                        'error': (
                            f'The following data files have already been used in another sequence annotation submission: '
                            f'{render_html_list(f_name_html)}'
                            + 'Please use different file names.'
                        )
                    }

                if existing_file["s3_etag"] == s3_file_etags[f_name]:
                    file_ids.append(str(existing_file["_id"]))
                    continue
            else:
                f_name_html = [f'<strong>{escape(f_name)}</strong>']
                return {
                    'error': (
                        f'The following data files have already been used in another read, assembly or sequence annotation submission: '
                        f'{render_html_list(f_name_html)}'
                        + 'Please use different file names.'
                    )
                }

        # df = DataFile().get_collection_handle().find_one({"file_location": file_location, "deleted": {"$ne": get_deleted_flag()}})
        # if df and df.get("s3_etag","") == s3_file_etags[f_name]:
        #   file_ids.append(str(df["_id"]))
        #   continue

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
        df["type"] = file_types[f_name]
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
            no_remote_location=(annotation_type == 'decoupled_annotation'),
        )
        file_ids.append(str(inserted["_id"]))
    form_data["files"] = file_ids
    form_data["filenames"] = files
    form_data["filetypes"] = files_type_list

    form_data.pop("id", None)
    annotation_rec = SequenceAnnotation().save_record(
        auto_fields={}, **form_data, target_id=seq_annotation_id
    )

    # schedule annotation submission in SubmisisonCollection
    table_data = htags.generate_table_records(
        profile_id=profile_id,
        da_object=SequenceAnnotation(profile_id=profile_id),
        additional_columns=generate_additional_columns(profile_id),
    )
    result = Submission().make_seq_annotation_submission_uploading(
        sub_id, [str(annotation_rec["_id"])]
    )
    if result["status"] == "error":
        return {
            "success": "Annotation has been saved but not scheduled to submit as the submission is already in progress. Please submit it later",
            "table_data": table_data,
            "component": "seqannotation",
        }
    tx.assign_files_to_account(sub_id, file_ids)
    return {
        "success": "Annotation submission has been scheduled, you will be notified when it is complete",
        "table_data": table_data,
        "component": "seqannotation",
    }


def build_submission_dom(is_new=True):
    """
     <SUBMISSION_SET>
     <SUBMISSION>
    <ACTIONS>
       <ACTION>
          <ADD/>
       </ACTION>
     </ACTIONS>
     </SUBMISSION>
     </SUBMISSION_SET>
    """
    action_str = "ADD"
    if not is_new:
        action_str = "MODIFY"
    submission_set = ET.Element("SUBMISSION_SET")
    submission = ET.SubElement(submission_set, "SUBMISSION")
    actions = ET.SubElement(submission, "ACTIONS")
    action = ET.SubElement(actions, "ACTION")
    add = ET.SubElement(action, action_str)
    return submission_set


def build_analysis_dom(seq_annotation, sub):
    """
        <ANALYSIS_SET>
        <ANALYSIS alias="YF3059">
            <TITLE>Y chromosome sequence STR analysis using lobSTR</TITLE>
            <DESCRIPTION>Y chromosome sequence STR analysis using lobSTR</DESCRIPTION>
            <STUDY_REF accession="ERP011288"/>
            <SAMPLE_REF accession="ERS1023190"/>
            <RUN_REF accession="ERR1198112"/>
            <ANALYSIS_TYPE>
                <SEQUENCE_ANNOTATION/>
            </ANALYSIS_TYPE>
            <FILES>
                <FILE filename="STR_for_YF03059_20151228.tab.gz" filetype="tab" checksum_method="MD5"
                    checksum="9f2976d079c10b111669b32590d1eb3e"/>
            </FILES>
        </ANALYSIS>
    </ANALYSIS_SET>
    """
    if seq_annotation:
        # analysis_set = ET.Element("ANALYSIS_SET")
        analysis = ET.Element("ANALYSIS", alias=str(seq_annotation["_id"]))
        ET.SubElement(analysis, "TITLE").text = seq_annotation["title"]
        ET.SubElement(analysis, "DESCRIPTION").text = seq_annotation["description"]
        ET.SubElement(analysis, "STUDY_REF").set("accession", seq_annotation["study"])
        ET.SubElement(analysis, "SAMPLE_REF").set("accession", seq_annotation["sample"])
        # ENA's schema (SRA.analysis.xsd) requires experiments to precede runs
        for experiment in seq_annotation.get("experiment") or []:
            ET.SubElement(analysis, "EXPERIMENT_REF").set("accession", experiment)
        for run in seq_annotation.get("run") or []:
            ET.SubElement(analysis, "RUN_REF").set("accession", run)
        analysis_type = ET.SubElement(analysis, "ANALYSIS_TYPE")
        ET.SubElement(analysis_type, "SEQUENCE_ANNOTATION")
        files = ET.SubElement(analysis, "FILES")
        for f in seq_annotation["files"]:
            file = DataFile().get_record(f)
            if file:
                file_elm = ET.SubElement(files, "FILE")
                file_elm.set("filename", f'{str(sub["_id"])}/reads/{file["file_name"]}')
                file_elm.set("filetype", file["type"])
                file_elm.set("checksum_method", "MD5")
                file_elm.set("checksum", file["file_hash"])

        return analysis


def reset_seq_annotation_submission_status(sub_id):
    doc = Submission().get_collection_handle().find_one({"_id": sub_id})
    l = len(doc["seq_annotations"])
    if l > 0:
        status = "pending"
    else:
        status = "complete"
    Submission().get_collection_handle().update_one(
        {"_id": sub_id}, {"$set": {"seq_annotation_status": status}}
    )


def webin_login(credentials):
    # The (user token, password) of the credentials or
    # COPO's credentials if they are None
    if credentials:
        return credentials["user_token"], credentials["password"]
    return user_token, pass_word


def submit_ena_dtol_v2(
    submission_dom, analysis_dom, sub, seq_annotation_ids, credentials=None
):
    webin = ET.Element("WEBIN")
    webin.append(submission_dom)
    webin.append(analysis_dom)
    xml_str = ET.tostring(webin, encoding='utf8', method='xml')
    logger.debug(xml_str)

    try:
        response = ena_requests.post_webin_xml(
            ena_v2_service_async, *webin_login(credentials), xml_str
        )
        receipt = response.text
        logger.log("ENA RECEIPT " + receipt)
        print(receipt)
        if response.status_code == requests.codes.ok:
            # receipt = subprocess.check_output(curl_cmd, shell=True)
            return handle_async_receipt(receipt, sub, seq_annotation_ids, credentials)
        else:
            logger.error(f"General Error {response.status_code} {response.text}")
            message = (
                'API call error '
                + "Submitting project xml to ENA via CURL. CURL command is: "
                + ena_v2_service_async
            )
            notify_annotation_status(
                data={"profile_id": sub["profile_id"]},
                msg=message,
                action="error",
                html_id="annotation_info",
            )
            reset_seq_annotation_submission_status(sub["_id"])
    except ET.ParseError as e:
        logger.exception(e)
        message = (
            " Unrecognised response from ENA - "
            + str(receipt)
            + " Please try again later, if it persists contact admins"
        )
        notify_annotation_status(
            data={"profile_id": sub["profile_id"]},
            msg=message,
            action="error",
            html_id="annotation_info",
        )
        reset_seq_annotation_submission_status(sub["_id"])
        return False
    except Exception as e:
        logger.exception(e)
        message = (
            'API call error '
            + "Submitting project xml to ENA via CURL. href is: "
            + ena_v2_service_async
        )
        notify_annotation_status(
            data={"profile_id": sub["profile_id"]},
            msg=message,
            action="error",
            html_id="annotation_info",
        )
        reset_seq_annotation_submission_status(sub["_id"])
        return False


def get_project_accession(sub_id):
    # Read from the database because the project may have been
    # registered after the submission record was loaded
    doc = (
        Submission()
        .get_collection_handle()
        .find_one({'_id': ObjectId(sub_id)}, {'accessions.project': 1})
    )
    projects = ((doc or {}).get('accessions') or {}).get('project') or [{}]
    return projects[0].get('accession', '')


def get_or_register_project(sub):
    # Return (project accession, error) of the profile's project.
    # The project is registered with ENA if the profile does not have one.
    accession = get_project_accession(sub['_id'])
    if accession:
        return accession, ''

    notify_annotation_status(
        data={'profile_id': sub['profile_id']},
        msg='Registering project',
        action='info',
        html_id='annotation_info',
    )

    try:
        result = EnaReads(submission_id=str(sub['_id'])).register_project()
        accession = get_project_accession(sub['_id'])
    except Exception as e:
        logger.exception(e)
        result = {}

    if result.get('status') and accession:
        return accession, ''
    return '', 'Project could not be registered with ENA. ' + (
        result.get('message') or 'Please try again later.'
    )


def fail_decoupled_annotation(annotation_id, sub, error):
    SequenceAnnotation().update_seq_annotation_error([annotation_id], None, error)
    notify_annotation_status(
        data={'profile_id': sub['profile_id']},
        msg=error,
        action='error',
        html_id='annotation_info',
    )


def submit_decoupled_annotation(seq_annotation, sub, credentials=None):
    # Validate and submit a GFF3 annotation with Webin-CLI (-context annotation).
    # NB: Both annotations from Sequence annotation forms and from reads manifests
    # under Biodata profiles use the same function.
    profile_id = sub['profile_id']
    annotation_id = str(seq_annotation['_id'])
    gff3_file = DataFile().get_record(seq_annotation['files'][0])

    study = seq_annotation.get('study')
    if not study:
        study, error = get_or_register_project(sub)
        if error:
            # Remove it from the pending list so that it is not retried until
            # the user resubmits it
            Submission().update_seq_annotation_submission(
                sub_id=str(sub['_id']), seq_annotation_id=annotation_id
            )
            fail_decoupled_annotation(annotation_id, sub, error)
            return
        SequenceAnnotation().set_study(annotation_id, study)

    helper = EnaSubmissionHelper(
        profile_id=profile_id, submission_id=str(sub['_id']), credentials=credentials
    )
    notify_annotation_status(
        data={'profile_id': profile_id},
        msg='Validating GFF3 annotation',
        action='info',
        html_id='annotation_info',
    )
    accession, error = submit_decoupled_annotation_with_webin_cli(
        helper,
        name=f"{seq_annotation['title']}_{annotation_id}",
        study=study,
        primary_id=seq_annotation['primary_id'],
        gff3_path=gff3_file['file_location'],
        description=seq_annotation['description'],
        work_dir=Path(settings.MEDIA_ROOT)
        / 'ena_annotation_files'
        / profile_id
        / annotation_id,
    )

    # Remove it from the pending list either way, like assemblies
    Submission().update_seq_annotation_submission(
        sub_id=str(sub['_id']), seq_annotation_id=annotation_id
    )

    if accession:
        SequenceAnnotation().add_accession(annotation_id, accession)
        # Add each item of a list ($each)
        Submission().add_annotation_accessions(
            sub['_id'], [{'alias': annotation_id, 'accession': accession}]
        )
        notify_annotation_status(
            data={'profile_id': profile_id},
            msg='GFF3 annotation has been submitted',
            action='info',
            html_id='annotation_info',
        )
        return

    fail_decoupled_annotation(annotation_id, sub, error)


def handle_async_receipt(receipt, sub, seq_annotation_ids, credentials=None):
    async_receipt = ena_receipts.parse_async_receipt(receipt)
    return Submission().update_seq_annotation_submission_async(
        sub["_id"],
        async_receipt.poll_href,
        seq_annotation_ids,
        async_receipt.submission_id,
        ena_account=ena_accounts.account_of(credentials),
    )


def process_seq_annotation_pending_submission():
    # submit images
    submissions = Submission().get_seq_annotation_pending_submission()
    # sub_ids = []
    if not submissions:
        return

    for sub in submissions:
        notify_annotation_status(
            data={"profile_id": sub["profile_id"]},
            msg="Sequence annotation submitting...",
            action="info",
            html_id="annotation_info",
        )
        try:
            credentials = ena_accounts.resolve(sub)
        except ena_accounts.EnaAccountError as e:
            # The submission remains in `sending` so that it is tried again later
            notify_annotation_status(
                data={"profile_id": sub["profile_id"]},
                msg=str(e),
                action="error",
                html_id="annotation_info",
            )
            continue

        # sub_ids.append(sub["_id"])
        analysis_set_dom_new = ET.Element("ANALYSIS_SET")
        analysis_set_dom_edit = ET.Element("ANALYSIS_SET")
        seq_annotation_id_new = []
        seq_annotation_id_edit = []

        for seq_annotation_id in sub["seq_annotations"]:
            seq_annotation = SequenceAnnotation().get_record(seq_annotation_id)
            if not seq_annotation:
                logger.log("Seq annotation not found " + seq_annotation_id)
                message = " Seq annotation not found " + seq_annotation_id
                notify_annotation_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=message,
                    action="error",
                    html_id="annotation_info",
                )
                Submission().update_seq_annotation_submission(
                    sub_id=str(sub["_id"]), seq_annotation_id=seq_annotation_id
                )
                continue

            # Skip decoupled annotation types because they are submitted
            # separately via the `submit_decoupled_annotation` function
            if (
                seq_annotation.get('annotation_type') or 'sequence_annotation'
            ) == 'decoupled_annotation':
                submit_decoupled_annotation(seq_annotation, sub, credentials)
                continue

            # Build the analysis DOM for sequence annotation types
            analysis_dom = build_analysis_dom(seq_annotation, sub)
            if seq_annotation.get("accession", ""):
                analysis_set_dom_edit.append(analysis_dom)
                seq_annotation_id_edit.append(seq_annotation_id)
            else:
                analysis_set_dom_new.append(analysis_dom)
                seq_annotation_id_new.append(seq_annotation_id)

        if len(seq_annotation_id_new) > 0:
            submission_dom = build_submission_dom(is_new=True)
            submit_ena_dtol_v2(
                submission_dom,
                analysis_set_dom_new,
                sub,
                seq_annotation_id_new,
                credentials,
            )
        if len(seq_annotation_id_edit) > 0:
            submission_dom = build_submission_dom(is_new=False)
            submit_ena_dtol_v2(
                submission_dom,
                analysis_set_dom_edit,
                sub,
                seq_annotation_id_edit,
                credentials,
            )


def poll_asyn_seq_annotation_submission_receipt():
    submissions = Submission().get_async_seq_annotation_submission()

    for submission in submissions:

        def notify_error(message, profile_id=submission["profile_id"]):
            notify_annotation_status(
                data={"profile_id": profile_id},
                msg=message,
                action="error",
                html_id="annotation_info",
            )

        for seq_annotation_sub in submission["seq_annotation_submission"]:
            try:
                login = webin_login(
                    ena_accounts.credentials_for(seq_annotation_sub.get("ena_account"))
                )
            except ena_accounts.EnaAccountError as e:
                logger.error(f"{seq_annotation_sub['href']} was not polled: {e}")
                continue

            finished, accessions = ena_receipts.poll_receipt(
                seq_annotation_sub["href"],
                *login,
                on_receipt=lambda tree: handle_submit_receipt(
                    submission, tree, seq_annotation_sub["id"]
                ),
                on_error=notify_error,
            )
            if finished:
                if not accessions:
                    notify_annotation_status(
                        data={"profile_id": submission["profile_id"]},
                        msg="Error submitting annotation - no accessions found",
                        action="info",
                        html_id="annotation_info",
                    )
                    continue
                elif accessions["status"] == "ok":
                    msg = (
                        "Last Sequence Annotation Submitted:  - Seq Annotation Access: "
                        + ','.join(str(x["accession"]) for x in accessions["accession"])
                    )  # + " - Biosample ID: " + accessions["biosample_accession"]

                    table_data = htags.generate_table_records(
                        profile_id=submission["profile_id"],
                        da_object=SequenceAnnotation(
                            profile_id=submission["profile_id"]
                        ),
                        additional_columns=generate_additional_columns(
                            submission["profile_id"]
                        ),
                    )
                    # notify_annotation_status(data={"profile_id": submission["profile_id"], "table_data": table_data, "component": "seqannotation"}, msg=msg, action="refresh_table", )
                    notify_annotation_status(
                        data={
                            "profile_id": submission["profile_id"],
                            "table_data": table_data,
                            "component": "seqannotation",
                        },
                        msg=msg,
                        action="info",
                        html_id="annotation_info",
                    )

                else:
                    msg = (
                        "Sequence Annotation Submission Rejected: <p>"
                        + accessions["msg"]
                        + "</p>"
                    )
                    notify_annotation_status(
                        data={"profile_id": submission["profile_id"]},
                        msg=msg,
                        action="error",
                        html_id="annotation_info",
                    )
                    Submission().update_seq_annotation_submission(
                        sub_id=str(submission["_id"]),
                        submission_id=seq_annotation_sub["id"],
                    )

                # notify_annotation_status(data={"profile_id": submission["profile_id"]}, msg="", action="hide_sub_spinner",
                #            html_id="annotation_info")


def handle_submit_receipt(sub, tree, seq_annotation_sub_id):
    success_status = tree.get('success')
    seq_annotation_ids = []
    if success_status == 'false':
        msg = ""
        for child in tree.iter():
            if child.tag == 'ANALYSIS':
                seq_annotation_ids.append(child.get('alias'))

        error_blocks = tree.find('MESSAGES').findall('ERROR')
        for error in error_blocks:
            msg += error.text + "<br>"
        if not msg:
            msg = "Undefined error"
        status = {"status": "error", "msg": msg}
        # print(status)
        notify_annotation_status(
            data={"profile_id": sub["profile_id"]},
            msg=msg,
            action="error",
            html_id="annotation_info",
        )
        # Submission().update_seq_annotation_submission_error(str(sub["_id"]), seq_annotation_sub_id, msg)
        SequenceAnnotation().update_seq_annotation_error(
            seq_annotation_ids, seq_annotation_sub_id, msg
        )
        logger.error(msg)
        return status
    else:
        # retrieve id and update record
        # return get_biosampleId(receipt, sample_id, collection_id)
        return get_accession(tree, sub["_id"], seq_annotation_sub_id)


def get_accession(tree, sub_id, submission_id):
    '''parsing ENA sample bundle accessions from receipt and
    storing in sample and submission collection object'''
    # tree = ET.fromstring(receipt)
    annotation_accession = (
        Submission()
        .get_collection_handle()
        .find_one(
            {"_id": ObjectId(sub_id)}, {"accessions.seq_annotations.accession": 1}
        )
    )
    submission_accession = []

    for child in tree.iter():
        if child.tag == 'ANALYSIS':
            seq_annotation_id = child.get('alias')
            accession = child.get('accession')

            SequenceAnnotation().add_accession(seq_annotation_id, accession)
            if accession not in annotation_accession:
                submission_accession.append(
                    {"alias": seq_annotation_id, "accession": accession}
                )
    if submission_accession:
        Submission().add_annotation_accessions(sub_id, submission_accession)
        Submission().update_seq_annotation_submission(
            sub_id, submission_id=submission_id
        )

    accessions = {"accession": submission_accession, "status": "ok"}
    return accessions


def update_seq_annotation_submission_pending():
    subs = Submission().get_seq_annotation_file_uploading()
    all_uploaded_sub_ids = []
    for sub in subs:
        all_file_uploaded = True
        for seq_annotation_id in sub["seq_annotations"]:
            seq_annotation = SequenceAnnotation().get_record(seq_annotation_id)

            if not seq_annotation:
                Submission().update_seq_annotation_submission(
                    sub_id=str(sub["_id"]), seq_annotation_id=seq_annotation_id
                )
                continue

            annotation_type = (
                seq_annotation.get('annotation_type') or 'sequence_annotation'
            )

            for f in seq_annotation["files"]:
                ena_file = (
                    EnaFileTransfer()
                    .get_collection_handle()
                    .find_one({"file_id": f, "profile_id": sub["profile_id"]})
                )
                if not ena_file:
                    # It should not happen
                    logger.error("file not found " + f)
                    continue

                if annotation_type == 'decoupled_annotation':
                    transfer_status = tx.get_transfer_status(ena_file)
                    done = (
                        transfer_status != tx.TransferStatus.FAILED
                        and transfer_status >= tx.TransferStatus.DOWNLOADED_TO_LOCAL
                    )
                else:
                    done = ena_file['status'] == 'complete'

                if not done:
                    all_file_uploaded = False
                    break

        if all_file_uploaded:
            all_uploaded_sub_ids.append(sub["_id"])

    if all_uploaded_sub_ids:
        Submission().update_seq_annotation_submission_pending(all_uploaded_sub_ids)


def submit_seq_annotation(profile_id, target_ids, target_id):
    sub_id = None
    if profile_id:
        submissions = Submission().get_all_records_columns(
            filter_by={
                "profile_id": profile_id,
                "repository": "ena",
                "deleted": {"$ne": get_deleted_flag()},
            }
        )
        if submissions and len(submissions) > 0:
            sub_id = str(submissions[0]["_id"])
            target_ids = target_ids or ([target_id] if target_id else [])
            if target_ids:
                result = Submission().make_seq_annotation_submission_uploading(
                    sub_id, target_ids
                )
                if result['status'] == 'success':
                    annotations = SequenceAnnotation().get_records(target_ids)
                    tx.assign_files_to_account(
                        sub_id, [f for a in annotations for f in a.get('files', [])]
                    )
                return result

    return dict(
        status='error',
        message="System error. Sequence annotation submission has not been scheduled! Please contact system administrator.",
    )


def generate_additional_columns(profile_id):
    result = []
    submissions = Submission().get_records_by_field("profile_id", profile_id)

    ena_files = (
        SequenceAnnotation()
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
    ena_files_map = {
        ena_file["accession"]: ena_file.get("ecs_location", "")
        for ena_file in list(ena_files)
    }

    if submissions and len(submissions) > 0:
        project_accessions = submissions[0].get("accessions", []).get("project", [])
        if project_accessions:
            ecs_locations_with_file_archived = []
            seq_annotation_accessions = (
                submissions[0].get("accessions", []).get("seq_annotation", [])
            )
            if seq_annotation_accessions:
                assession_map = get_analysis_files_status_by_project(
                    project_accessions[0].get("accession"),
                    "SEQUENCE_ANNOTATION",
                    **account_login(submissions[0]),
                )
                result = [
                    {
                        "_id": ObjectId(accession_obj["alias"]),
                        "ena_file_processing_status": assession_map.get(
                            accession_obj["accession"], ""
                        ),
                    }
                    for accession_obj in seq_annotation_accessions
                    if accession_obj.get("accession", "")
                ]
                ecs_locations_with_file_archived = [
                    ena_files_map[accession_obj["accession"]]
                    for accession_obj in seq_annotation_accessions
                    if accession_obj.get("accession", "")
                    and "File archived"
                    in assession_map.get(accession_obj["accession"], "")
                ]
                EnaFileTransfer().complete_remote_transfer_status_by_ecs_path(
                    ecs_locations=ecs_locations_with_file_archived
                )

    return pd.DataFrame.from_dict(result)
