import os
from datetime import datetime, timedelta
from pathlib import Path

from django.conf import settings
from django.utils.html import escape

from common.dal.copo_da import DataFile
from common.dal.sample_da import Source
from common.dal.submission_da import Submission
from common.lookup.copo_enums import Loglvl
from common.repositories.bioimage import upload as bioimage_upload
from common.repositories.ena.validation_messages import MESSAGES
from common.schemas.utils import data_utils
from common.utils.helpers import get_datetime, get_env
from common.utils.logger import logger
from common.utils.notifications import notify_frontend

BIOIMAGE_LOCAL_ARCHIVE_PARENT_PATH = f"{get_env('MEDIA_PATH')}sample_images/archive"
BIOIMAGE_LOCAL_ARCHIVE_PATH = {
    "asg_specimen": f"{BIOIMAGE_LOCAL_ARCHIVE_PARENT_PATH}/ASG",
    "dtol_specimen": f"{BIOIMAGE_LOCAL_ARCHIVE_PARENT_PATH}/DToL",
    "erga_specimen": f"{BIOIMAGE_LOCAL_ARCHIVE_PARENT_PATH}/ERGA",
    "copo_specimen": f"{BIOIMAGE_LOCAL_ARCHIVE_PARENT_PATH}/COPO",
}

BIOIMAGE_PATH = f"{settings.MEDIA_ROOT}sample_images"
BIOIMAGE_ARCHIVE = f"{BIOIMAGE_PATH}/archive"
BIOIMAGE_THUMBNAIL = f"{BIOIMAGE_PATH}/thumbnail"

BIOIMAGE_SENT = {
    "asg_specimen": f"{BIOIMAGE_PATH}/ASG",
    "dtol_specimen": f"{BIOIMAGE_PATH}/DToL",
    "erga_specimen": f"{BIOIMAGE_PATH}/ERGA",
    "copo_specimen": f"{BIOIMAGE_PATH}/COPO",
}

BIOIMAGE_ERROR_STATUS = "bioimage_error"


def housekeeping_bioimage_archive():
    housekeep_timestamp = datetime.timestamp(datetime.now() + timedelta(days=-30))
    for type in 'ASG', 'DToL', 'ERGA', 'COPO':
        try:
            with os.scandir(BIOIMAGE_ARCHIVE + "/" + type) as ls:
                for file in ls:
                    if file.is_file() and os.path.getctime(file) < housekeep_timestamp:
                        os.remove(file)
        except FileNotFoundError as e:
            pass


def upload_bioimages_with_aspera():
    # Upload the `BIOIMAGE_SENT` folders to BioImage Archive.
    # Then, move them to the `BIOIMAGE_ARCHIVE` archive folder.
    return bioimage_upload.upload_with_aspera(
        list(BIOIMAGE_SENT.values()), BIOIMAGE_ARCHIVE
    )


def stop_retrying_bioimage_upload(
    submissions, complete_sub_ids, pending_sub_ids, output, now
):
    """Mark submissions whose BioImage upload failed to authenticate, and tell users.

    dtol_specimen is kept, so the images are uploaded next time. The renamed images
    stay in BIOIMAGE_SENT, which every BioImage upload sends in full. Submissions
    with samples still to send go back to 'pending' so those samples are not held up.
    """
    reason = next(
        (
            line.strip()
            for line in output.splitlines()
            if MESSAGES['aspera_auth_failed'] in line
        ),
        MESSAGES['aspera_auth_failed'],
    )
    error = (
        "The BioImage Archive rejected login credentials "
        f"({reason}). Images will not be resent until this is fixed."
    )
    logger.log(output, level=Loglvl.ERROR)
    logger.log(f"Bioimage was not submitted: {error}", level=Loglvl.ERROR)

    collection = Submission().get_collection_handle()
    collection.update_many(
        {"_id": {"$in": complete_sub_ids}},
        {
            "$set": {
                "dtol_status": BIOIMAGE_ERROR_STATUS,
                "bioimage_error": error,
                "date_modified": now,
            }
        },
    )
    collection.update_many(
        {"_id": {"$in": pending_sub_ids}},
        {
            "$set": {
                "dtol_status": "pending",
                "bioimage_error": error,
                "date_modified": now,
            }
        },
    )

    for profile_id in {sub["profile_id"] for sub in submissions}:
        notify_frontend(
            data={"profile_id": profile_id},
            msg=f"<br>Bioimage was not submitted: {escape(error)} "
            "Please contact the COPO team.",
            action="error",
            html_id="dtol_sample_info",
        )
        notify_frontend(
            data={"profile_id": profile_id},
            msg="",
            action="hide_sub_spinner",
            html_id="dtol_sample_info",
        )


def process_bioimage_pending_submission():
    # submit images
    submissions = Submission().get_bioimage_pending_submission()
    specimen_ids = []
    now = get_datetime()
    complete_sub_ids = []
    pending_sub_ids = []

    # imagePath = Path(settings.MEDIA_ROOT) / "sample_images"
    # sentPath = imagePath / "sent"

    for path in BIOIMAGE_SENT.values():
        Path(path).mkdir(parents=True, exist_ok=True)

    if not submissions:
        return

    for sub in submissions:
        notify_frontend(
            data={"profile_id": sub["profile_id"]},
            msg="Bioimage is being submitted",
            action="info",
            html_id="dtol_sample_info",
        )
        specimen_ids.extend(sub["dtol_specimen"])
        if len(sub["dtol_samples"]) == 0:
            complete_sub_ids.append(sub["_id"])
        else:
            pending_sub_ids.append(sub["_id"])

    sources = Source().get_sourcemap_by_specimens(specimen_ids)
    for specimenId in specimen_ids:
        source = sources[specimenId]
        type = source.get("sample_type", "copo_specimen")
        seqno = 0
        # if "last_bioimage_submitted" in source and  source["last_bioimage_submitted"]:
        #    lastSubImageDt[specimenId] = source["last_bioimage_submitted"]
        if "bioimage_archive_seq_no" in source and source["bioimage_archive_seq_no"]:
            seqno = source["bioimage_archive_seq_no"]
        try:
            with os.scandir(BIOIMAGE_PATH) as ls:
                for imageFile in ls:
                    if imageFile.name.upper().startswith(specimenId + "-"):
                        # we have a match
                        ##if specimenId not in lastSubImageDt or os.path.getctime(imageFile) > datetime.timestamp(
                        ##        lastSubImageDt[specimenId]):
                        newname = (
                            source["biosampleAccession"]
                            + "_"
                            + str(seqno + 1)
                            + os.path.splitext(imageFile)[1]
                        )
                        DataFile().update_bioimage_name(
                            imageFile.name,
                            newname,
                            f"{BIOIMAGE_LOCAL_ARCHIVE_PATH[type]}/{newname}",
                        )
                        os.rename(imageFile.path, Path(BIOIMAGE_SENT[type]) / newname)
                        try:
                            os.remove(f"{BIOIMAGE_THUMBNAIL}/{imageFile.name}")
                        except FileNotFoundError as e:
                            logger.log(e, level=Loglvl.ERROR)
                        seqno = seqno + 1
                        print(imageFile.name + " " + newname)

        finally:
            Source().add_fields(
                {
                    "last_bioimage_submitted": now,
                    "bioimage_archive_seq_no": seqno,
                    "date_modified": now,
                },
                source["_id"],
            )

    is_sent = False
    for path in BIOIMAGE_SENT.values():
        if len(os.listdir(path)) > 0:
            is_sent = True
            break

    if is_sent:
        return_code, output = upload_bioimages_with_aspera()
        if return_code == 0:
            notify_frontend(
                data={"profile_id": sub["profile_id"]},
                msg="<br>Bioimage has been submitted",
                action="info",
                html_id="dtol_sample_info",
            )
            logger.log(output)
        elif MESSAGES['aspera_auth_failed'] in output:
            stop_retrying_bioimage_upload(
                submissions, complete_sub_ids, pending_sub_ids, output, now
            )
            return
        else:
            # Other failures, such as network problems, may pass next time: the
            # submission stays 'bioimage_sending' and is retried after an hour
            logger.log(output, level=Loglvl.ERROR)
            logger.log("Bioimage was not submitted", level=Loglvl.ERROR)
            notify_frontend(
                data={"profile_id": sub["profile_id"]},
                msg="<br>Bioimage was not submitted due to an error",
                action="error",
                html_id="dtol_sample_info",
            )
            notify_frontend(
                data={"profile_id": sub["profile_id"]},
                msg="",
                action="hide_sub_spinner",
                html_id="dtol_sample_info",
            )
            print("error code", return_code, output)
            return
    else:
        notify_frontend(
            data={"profile_id": sub["profile_id"]},
            msg="<br>Bioimage was not submitted",
            action="info",
            html_id="dtol_sample_info",
        )

    # to handle the case of approving the submission in batch
    Submission().get_collection_handle().update_many(
        {"_id": {"$in": complete_sub_ids}},
        {
            "$set": {
                "dtol_specimen": [],
                "dtol_status": "complete",
                "date_modified": now,
            },
            "$unset": {"bioimage_error": ""},
        },
    )
    Submission().get_collection_handle().update_many(
        {"_id": {"$in": pending_sub_ids}},
        {
            "$set": {
                "dtol_specimen": [],
                "dtol_status": "pending",
                "date_modified": now,
            },
            "$unset": {"bioimage_error": ""},
        },
    )

    notify_frontend(
        data={"profile_id": sub["profile_id"]},
        msg="",
        action="hide_sub_spinner",
        html_id="dtol_sample_info",
    )
