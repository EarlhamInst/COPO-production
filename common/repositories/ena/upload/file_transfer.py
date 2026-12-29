import ftplib
import gzip
import hashlib
import os
import re
import ssl
import subprocess
import tempfile
import threading
import time
from datetime import datetime, timedelta
from enum import IntEnum
from pathlib import Path

from botocore.exceptions import ClientError
from bson import ObjectId
from django.conf import settings
from django.utils import timezone
from PIL import Image, ImageFile

from common.dal.copo_da import DataFile, EnaFileTransfer
from common.dal.profile_da import Profile
from common.lookup.copo_enums import Loglvl
from common.repositories import base as credential_resolver
from common.repositories.shared import aspera
from common.s3.s3Connection import S3Connection as s3
from common.utils.helpers import (
    get_datetime,
    get_env,
    get_not_deleted_flag,
    get_submission_handle,
)
from common.utils.logger import logger
from common.utils.notifications import notify_frontend, notify_submission_status
from src.apps.copo_core.models import StatusMessage, User
from src.apps.copo_file.utils.CopoFiles import create_image_thumbnail

WEBIN_USER_PASSWORD = get_env('WEBIN_USER_PASSWORD')
WEBIN_USER = get_env('WEBIN_USER')

# `ascp` connects on port 33001 by default but ENA
# uploads require port 22 to prevent `Failed to open TCP connection for SSH` error
ENA_ASPERA_PORT = 22

# Upper bound on a single file upload to ENA (using Aspera or FTP)
ENA_UPLOAD_TIMEOUT_SECONDS = 48 * 60 * 60
ENA_UPLOAD_HOST = 'webin2.ebi.ac.uk'

# curl -# prints e.g. "23.7%"; skip the decimal part in order to capture 23, not the tenths digit 7
_PCT_RE = re.compile(r'(\d{1,3})(?:\.\d+)?%')

# S3 error codes that mean "this will never succeed — don't retry".
_NON_RETRYABLE_S3_CODES = {"NoSuchBucket", "NoSuchKey", "AccessDenied", "404", "403"}

# After this many consecutive transient failures on the same record, give up
# and mark it failed. The user can resubmit to reset the counter.
_MAX_CONSECUTIVE_FAILURES = 5

# Number of days to retain notifications of data file transfer
# milestones in the notifications popover in the 
# top navigation before deleting them
MILESTONE_RETENTION_DAYS = 30

ImageFile.LOAD_TRUNCATED_IMAGES = True

Image.MAX_IMAGE_PIXELS = None


class PermanentTransferError(Exception):
    """Raised when a transfer failure is non-retryable (e.g. S3 object does not
    exist, access denied). The caller should mark the record as failed rather
    than reset it for retry."""

    pass


class TransferStatus(IntEnum):
    ARCHIVE = -2  # the file is archived, not in local_uploads folder
    ARCHIVE_COMPLETED_VALIDATION_IN_ENA = -4
    ARCHIVE_TRANSFERRED_TO_ENA = -3
    CHECKING_FOR_DOWNLOAD = -1
    DOWNLOADING_TO_LOCAL = 0
    DOWNLOADED_TO_LOCAL = 1
    TRANSFERRING_TO_ENA = 2
    TRANSFERRED_TO_ENA = 3
    COMPLETED_VALIDATION_IN_ENA = 4
    FAILED = 10  # terminal: will not retry without user action (resubmission)


TransferStatusNames = {
    TransferStatus.CHECKING_FOR_DOWNLOAD: "Checking for download",
    TransferStatus.DOWNLOADING_TO_LOCAL: "Downloading to local",
    TransferStatus.DOWNLOADED_TO_LOCAL: "Transferred to COPO",
    TransferStatus.TRANSFERRING_TO_ENA: "Transferring to ENA",
    TransferStatus.TRANSFERRED_TO_ENA: "Transferred to ENA",
    TransferStatus.COMPLETED_VALIDATION_IN_ENA: "Completed validation in ENA",
    TransferStatus.ARCHIVE: "The file is archived, need to download from COPO again",
    TransferStatus.ARCHIVE_TRANSFERRED_TO_ENA: "The file is archived, but transferred to ENA",
    TransferStatus.ARCHIVE_COMPLETED_VALIDATION_IN_ENA: "The file is archived, but completed validation in ENA",
    TransferStatus.FAILED: "Transfer failed — please resubmit to retry",
}

# -- Private helpers --


def _transfer_via_aspera(
    remote_path,
    file_paths,
    submission_id="",
    profile_id="",
    webin_user=None,
    webin_password=None,
):
    # Attempt file transfer to ENA using Aspera CLI.
    # webin_user/webin_password default to COPO's shared env credentials
    webin_user = webin_user or WEBIN_USER
    webin_password = webin_password or WEBIN_USER_PASSWORD

    _notify_transfer_method(
        "Aspera", f'Commencing transfer of {" ".join(file_paths)} to ENA', profile_id
    )

    return_code, output = run_ena_aspera_command(
        file_paths, f"{webin_user}:{remote_path}", webin_password
    )
    if return_code != 0:
        logger.error(
            f'Aspera transfer failed (rc={return_code}) for '
            f'{" ".join(file_paths)}: {output}'
        )
        return False

    logger.log(output)
    _notify_transfer_method(
        "Aspera",
        f'Transfer to {remote_path} for {" ".join(file_paths)} completed',
        profile_id,
    )
    return True


def _notify_transfer_method(method, message, profile_id=""):
    """Send transfer method notification to frontend via channels."""
    logger.log(f'[Transfer method: {method}] {message}')
    if profile_id:
        # Send to submission_status group (used by single cell, read, etc. submission pages)
        notify_frontend(
            action="info",
            msg=f'[{method}] {message}',
            data={"profile_id": profile_id},
            html_id="submission_info",
            group_name=f'submission_status_{profile_id}',
        )


def _progress_id_for(file_path, profile_id):
    base = os.path.basename(file_path) or file_path
    return f'tx_{profile_id}_{base}'.replace(' ', '_')


def _notify_transfer_progress(method, file_path, pct, profile_id, extra=None):
    """Emit an in-place progress update for a single file transfer."""
    if not profile_id:
        return
    progress_id = _progress_id_for(file_path, profile_id)
    data = {
        "profile_id": profile_id,
        "progress_id": progress_id,
        "pct": pct,
        "file": os.path.basename(file_path),
        "method": method,
    }
    if extra:
        data.update(extra)
    notify_frontend(
        action="progress",
        msg=f'[{method}] {os.path.basename(file_path)}: {pct}%',
        data=data,
        html_id="submission_info",
        group_name=f'submission_status_{profile_id}',
    )


def _write_netrc_file(host, login, password):
    """Write a netrc file granting curl --netrc-file access to `host` only,
    so the Webin password never appears in this process's argv (visible to
    other local users/processes via `ps`/`/proc/<pid>/cmdline` for the whole
    upload, which can run for hours). Caller is responsible for deleting the
    returned path once curl has finished with it.
    """
    fd, path = tempfile.mkstemp(prefix="copo_netrc_", text=True)
    os.close(fd)
    with open(path, "w") as f:
        f.write(f"machine {host}\nlogin {login}\npassword {password}\n")
    os.chmod(path, 0o600)
    return path


def _remote_ftp_size(ftp_host, remote_file, login, password, timeout=20):
    """Bytes already on ENA for remote_file, or 0 if absent/unknown.

    Used to decide whether to resume. Deliberately a plain ftplib SIZE on one
    control connection: `curl -I` on an FTP file URL also does CWD and a LIST
    over a data connection, which hung for 60s against Webin and defeated the
    point of the probe.

    FTP_TLS so the Webin password is not sent in clear text: login() issues
    AUTH TLS before USER/PASS. No PROT P is needed because SIZE never opens a
    data connection.

    Any failure (file not there yet, SIZE refused, login denied, timeout)
    answers 0, i.e. upload from the start — the behaviour before resume
    existed.
    """
    try:
        ftp = ftplib.FTP_TLS(
            ftp_host, timeout=timeout, context=ssl.create_default_context()
        )
    except Exception as e:
        logger.error(f'FTP size probe could not connect to {ftp_host}: {e}')
        return 0
    try:
        ftp.login(login, password)
        # SIZE is only defined for binary mode on many servers, vsftpd included.
        ftp.voidcmd("TYPE I")
        return ftp.size(remote_file) or 0
    except Exception as e:
        logger.log(f'FTP size probe found no resumable {remote_file}: {e}')
        return 0
    finally:
        try:
            ftp.quit()
        except Exception:
            try:
                ftp.close()
            except Exception:
                pass


def _build_ftp_upload_cmd(file_path, ftp_url, netrc_path, resume_from=0):
    """curl argv for uploading file_path to ftp_url.

    resume_from > 0 adds -C -, which makes curl APPEND from the remote file's
    current size instead of truncating and starting again. A 600GB upload that
    dies at 90% otherwise costs another full transfer.
    """
    # -# emits a progress bar to stderr; -N disables output buffering so we see it in real time
    cmd = [
        "curl",
        "-#",
        "-N",
        "-T",
        file_path,
        ftp_url,
        "--netrc-file",
        netrc_path,
        "--ftp-create-dirs",
        # Explicit FTPS: fail rather than fall back to clear text if TLS can't
        # be negotiated, so the Webin password and data are never sent unencrypted.
        "--ssl-reqd",
        "--retry",
        "3",
        "--retry-delay",
        "5",
    ]
    if resume_from > 0:
        cmd += ["-C", "-"]
    return cmd


def _do_ftp_transfers(
    ftp_base,
    file_paths,
    netrc_path,
    submission_id,
    profile_id,
    ftp_host=None,
    remote_path="",
    login=None,
    password=None,
):
    for file_path in file_paths:
        file_name = os.path.basename(file_path)
        ftp_url = f"{ftp_base}{file_name}"
        resume_from = (
            _remote_ftp_size(ftp_host, f"{remote_path}{file_name}", login, password)
            if ftp_host and login
            else 0
        )
        cmd = _build_ftp_upload_cmd(file_path, ftp_url, netrc_path, resume_from)

        if resume_from > 0:
            local_size = os.path.getsize(file_path) if os.path.exists(file_path) else 0
            logger.log(
                f'FTP resuming {file_path} at {resume_from} bytes'
                + (f' of {local_size}' if local_size else '')
            )
            _notify_transfer_method(
                "FTP", f'Resuming upload of {file_path} to ENA', profile_id
            )
        else:
            _notify_transfer_method("FTP", f'Uploading {file_path} to ENA', profile_id)

        deadline = time.time() + ENA_UPLOAD_TIMEOUT_SECONDS
        last_emit = 0.0
        last_pct = -1
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
            )
        except Exception as e:
            logger.error(f'FTP spawn failed for {file_path}: {e}')
            _notify_transfer_method(
                "FTP", f'Transfer failed for {file_path}', profile_id
            )
            
            # Record the failure so that users can see it in the notifications
            # popover after they leave the page or log out
            record_transfer_milestone(
                profile_id,
                StatusMessage.Event.FAILED,
                file_path,
                'could not start curl',
                submission_id,
            )
            return False

        try:
            assert proc.stderr is not None
            buf = b""
            while True:
                if time.time() > deadline:
                    proc.kill()
                    logger.error(f'FTP transfer timed out for {file_path}')
                    _notify_transfer_method(
                        "FTP", f'Transfer timed out for {file_path}', profile_id
                    )
                    
                    # Record the timeout so that users can see it in the notifications
                    # popover after they leave the page or log out
                    record_transfer_milestone(
                        profile_id,
                        StatusMessage.Event.FAILED,
                        file_path,
                        'timed out',
                        submission_id,
                    )
                    return False
                chunk = proc.stderr.read(64)
                if not chunk:
                    if proc.poll() is not None:
                        break
                    continue
                buf += chunk
                # curl -# updates in place with \r; split on \r or \n
                parts = re.split(rb'[\r\n]', buf)
                buf = parts[-1]
                for part in parts[:-1]:
                    text = part.decode(errors="replace").strip()
                    if not text:
                        continue
                    m = _PCT_RE.search(text)
                    if not m:
                        continue
                    pct = int(m.group(1))
                    now = time.time()
                    if pct != last_pct and (now - last_emit >= 1.0 or pct in (0, 100)):
                        _notify_transfer_progress("FTP", file_path, pct, profile_id)
                        last_emit = now
                        last_pct = pct
            rc = proc.wait()
            if rc != 0:
                err_tail = proc.stdout.read() if proc.stdout else b""
                logger.error(
                    f'FTP transfer failed (rc={rc}) for {file_path}: {err_tail!r}'
                )
                _notify_transfer_method(
                    "FTP", f'Transfer failed for {file_path}', profile_id
                )
                
                # Record the curl's exit code so that users can see in the
                # notifications popover why the upload failed after
                # they leave the page or log out
                record_transfer_milestone(
                    profile_id,
                    StatusMessage.Event.FAILED,
                    file_path,
                    f'curl exit {rc}',
                    submission_id,
                )
                return False
            _notify_transfer_progress("FTP", file_path, 100, profile_id, {"done": True})
            _notify_transfer_method(
                "FTP", f'Transfer of {file_path} completed', profile_id
            )
        except Exception as e:
            try:
                proc.kill()
            except Exception:
                pass
            logger.error(f'FTP transfer error for {file_path}: {e}')
            _notify_transfer_method(
                "FTP", f'Transfer failed for {file_path}', profile_id
            )
            
            # Record the failure so that users can see in the
            # notifications popover that the upload failed
            record_transfer_milestone(
                profile_id,
                StatusMessage.Event.FAILED,
                file_path,
                'unexpected error',
                submission_id,
            )
            return False

    return True


def _transfer_via_ftp(
    remote_path,
    file_paths,
    submission_id="",
    profile_id="",
    webin_user=None,
    webin_password=None,
):
    # Attempt file transfer to ENA using FTP via curl
    webin_user = webin_user or WEBIN_USER
    webin_password = webin_password or WEBIN_USER_PASSWORD
    # FTP basic-auth wants just the Webin token (before '@'), not the full domain.
    webin_token = webin_user.split("@")[0]
    ftp_host = ENA_UPLOAD_HOST

    # File names are appended directly to `remote_path` so, it must end with a
    # slash separator for example 'abc/reads', otherwise a file upload
    # like 'abc/readsfile.fq.gz' would be incorrect
    if remote_path and not remote_path.endswith('/'):
        remote_path += '/'

    ftp_base = f"ftp://{ftp_host}/{remote_path}"

    netrc_path = _write_netrc_file(ftp_host, webin_token, webin_password)
    try:
        return _do_ftp_transfers(
            ftp_base,
            file_paths,
            netrc_path,
            submission_id,
            profile_id,
            ftp_host=ftp_host,
            remote_path=remote_path,
            login=webin_token,
            password=webin_password,
        )
    finally:
        os.remove(netrc_path)


def make_transfer_record(
    file_id,
    submission_id,
    remote_location=None,
    no_remote_location=False,
    etag="default",
):
    # etag: with etag, it means the file exists in ECS/MinIO,  if you don't need to check for the file existence, don't pass etag
    # make transfer object
    result = True
    file = DataFile().get_record(file_id)
    tx = dict()
    if not no_remote_location:
        remote_location = (
            remote_location if remote_location else submission_id + "/reads/"
        )
        tx["remote_path"] = remote_location

    tx["local_path"] = file["file_location"]
    tx["ecs_location"] = file["ecs_location"]
    tx["file_id"] = str(file["_id"])
    tx["profile_id"] = file["profile_id"]
    tx["file_type"] = file["type"]
    # tx["status"] = "pending"
    tx["submission_id"] = submission_id
    tx["deleted"] = get_not_deleted_flag()
    # N.B. Transfer Status
    # 0 transfer complete
    # 1 check for presences of file on ecs
    # 2 transfer to COPO
    # 3 check for gzip
    # 4 check for md5ß  -- complete if no remote location
    # 5 transfer to ENA -- complete if transfer to ENA is successful, ena_complete if ENA validation is successful
    # 10 Error
    # tx["transfer_status"] = 1

    need_update = False
    ena_file = (
        EnaFileTransfer()
        .get_collection_handle()
        .find_one({"local_path": file["file_location"]})
    )
    if not ena_file:
        if not etag:
            return False, f"Please upload the file {file['file_name']} to COPO first"
        ena_file = {
            "status": "pending",
            "remote_path": remote_location,
            "transfer_status": 1,
            "created": get_datetime(),
        }
        tx["created"] = get_datetime()
        tx["transfer_status"] = 1
        need_update = True

    if ena_file["status"] != "processing":
        if not no_remote_location and remote_location:
            if ena_file.get("remote_path", "") != remote_location:
                # if remote location is different, update it and transfer it again to ENA
                if get_transfer_status(ena_file) >= TransferStatus.DOWNLOADED_TO_LOCAL:
                    tx["transfer_status"] = 5
                elif get_transfer_status(ena_file) in [
                    TransferStatus.ARCHIVE,
                    TransferStatus.ARCHIVE_TRANSFERRED_TO_ENA,
                    TransferStatus.ARCHIVE_COMPLETED_VALIDATION_IN_ENA,
                ]:
                    tx["transfer_status"] = 1
                    tx["is_archived"] = False
                tx["remote_path"] = remote_location
                need_update = True

        # Re-download data files from S3 locally since data files deleted by
        # `housekeep_local_uploads` and flagged as archived are required
        # for re-download.
        if (
            no_remote_location
            and get_transfer_status(ena_file) == TransferStatus.ARCHIVE
        ):
            tx['transfer_status'] = 1
            tx['is_archived'] = False
            need_update = True

        # If the previous attempt was marked failed (or legacy "error"), a
        # resubmission should reset it to pending so the pipeline retries.
        if ena_file.get("status") in ("failed", "error") or ena_file.get(
            "transfer_status"
        ) == int(TransferStatus.FAILED):
            tx["transfer_status"] = 1
            tx["failure_count"] = 0
            tx["failure_reason"] = ""
            need_update = True

        if not need_update:
            return True, "Transfer record already exists for this file"

        tx["last_checked"] = get_datetime()
        tx["status"] = "pending"
        EnaFileTransfer().get_collection_handle().update_one(
            {"local_path": file["file_location"]}, {"$set": tx}, upsert=True
        )
    else:
        logger.log(
            "The file is downloading, will not download it again: " + tx["local_path"]
        )
    return True, "Transfer record created successfully"


def check_for_stuck_transfers():
    # N.B. called from celery
    processing_tx = EnaFileTransfer().get_processing_transfers()
    if processing_tx:
        for tx in processing_tx:
            '''
            check how long this has been processing. transfers can be allowed up to a day, but s3check, gzip and md5 should be quite quick,
            so should be reset
            to pending after a few minutes as they are probably stuck
            '''
            tx_status = tx["transfer_status"]
            chk = tx["last_checked"]
            delta = datetime.utcnow() - chk
            if tx_status in (1, 3, 4):
                # these are the processes which should be quick
                if delta.total_seconds() > 60 * 10:
                    EnaFileTransfer().set_pending(tx["_id"])
                    logger.log("resetting to pending transfer: " + tx["local_path"])
            elif tx_status == 2:
                # these are the processes which could take a long time so should have a much longer timeout
                if delta.total_seconds() > 60 * 60 * 12:
                    EnaFileTransfer().set_pending(tx["_id"])
                    logger.log("resetting to pending transfer: " + tx["local_path"])
            elif tx_status == 5:
                # upload to ENA: last_checked is not updated while the upload runs, so this
                # must outlast the upload's own timeout (plus margin) or a still-running
                # upload is reset and started a second time
                if delta.total_seconds() > ENA_UPLOAD_TIMEOUT_SECONDS + 60 * 60:
                    EnaFileTransfer().set_pending(tx["_id"])
                    logger.log("resetting to pending transfer: " + tx["local_path"])


def record_transfer_milestone(
    profile_id, event, file_path, detail='', submission_id=''
):
    '''Stores a milestone of a data file transfer i.e.
    started, resumed, completed or failed so that users can
    see what happened to their uploads after they leave
    the submission page or log out

    The latest milestone of a profile's owner is shown in the
    notifications popover in the top navigation bar and the latest
    milestones of a profile are shown as an alert message in the sidebar
    on the right hand side of the page under the `Info` panel tab.
    '''
    if not profile_id:
        return

    try:
        owner_id = Profile().get_record(ObjectId(profile_id))['user_id']
        message = os.path.basename(file_path) or file_path
        if detail:
            message += f': {detail}'
        StatusMessage.objects.create(
            message_owner_id=owner_id,
            profile_id=str(profile_id),
            submission_id=str(submission_id) or None,
            event=event,
            message=message,
        )
    except Exception as e:
        logger.error(f'Could not store the {event} milestone of {file_path}: {e}')


def _notify_transfer(profile_id, message, action="info"):
    """Push a transfer event to the submission info sidebar."""
    if not profile_id:
        return
    try:
        notify_submission_status(
            action=action,
            msg=message,
            data={"profile_id": str(profile_id)},
            html_id="submission_info",
        )
    except Exception as e:
        logger.error(f"_notify_transfer: failed to push notification: {e}")


def _notify_copo_download_progress(profile_id, local_path, pct, done=False):
    # Push an in-place progress bar update for an ECS to COPO download
    if not profile_id:
        return
    base = os.path.basename(local_path) or local_path
    progress_id = f'copo_dl_{profile_id}_{base}'.replace(' ', '_')
    try:
        notify_submission_status(
            action="progress",
            msg=f'[COPO] {base}: {pct}%',
            data={
                "profile_id": str(profile_id),
                "progress_id": progress_id,
                "pct": pct,
                "file": base,
                "method": "COPO",
                "done": done,
            },
            html_id="submission_info",
        )
    except Exception as e:
        logger.error(f"_notify_copo_download_progress: failed to push: {e}")


def process_pending_file_transfers():
    # get pending transfers
    docs = EnaFileTransfer().get_pending_transfers()
    # N.B. Transfer Status
    # 0 transfer complete
    # 1 check for presences of file on ecs
    # 2 transfer to COPO
    # 3 check for gzip
    # 4 check for md5
    # 5 transfer to ENA
    if docs:
        # Atomically claim each candidate (pending -> processing) so a
        # concurrent beat tick / gevent greenlet can't pick up the same record
        # and upload the same file twice. Each claim is a single match-and-set,
        # so only the winner gets the doc back; losers get None and are skipped.
        # (Replaces the old bulk read-then-set_processing, which raced.)
        eft = EnaFileTransfer()
        claimed = []
        for tx in docs:
            won = eft.claim_pending_transfer(tx["_id"])
            if won is not None:
                claimed.append(won)
            else:
                logger.debug(
                    f"Transfer {tx.get('_id')} already claimed by another worker; skipping"
                )
        docs = claimed

        for tx in docs:
            try:
                # set userdetails to active_task for notifications to work
                pid = tx["profile_id"]
                uid = Profile().get_record(ObjectId(pid))["user_id"]
                user = User.objects.get(pk=uid)
                ud = user.userdetails
                ud.active_task = True
                ud.save()
            except Exception as e:
                logger.error(
                    f"Skipping transfer record {tx.get('_id')} "
                    f"(profile_id={tx.get('profile_id')!r}, local_path={tx.get('local_path')!r}): "
                    f"{e}"
                )
                # Mark the bad record as pending again so we don't leave it orphaned
                # in 'processing' forever. It will either be fixed or keep erroring
                # each tick, which is visible in the logs.
                try:
                    EnaFileTransfer().set_pending(tx["_id"])
                except Exception as inner:
                    logger.error(
                        f"Failed to reset bad transfer record {tx.get('_id')}: {inner}"
                    )
                continue

            tx_status = tx["transfer_status"]

            if tx_status == 1:
                # check if is on ECS
                # chk = check_file_in_ecs(tx)
                chk = (
                    True  # for now, as all files should be in ECS before they get here
                )
                if not chk:
                    # not much we can do here...this should not happen, just update last checked
                    logger.error(tx["local_path"] + " not in ecs ")
                    reset_status_counter(tx, user=user)
                else:
                    # no need to update last checked
                    increment_status_counter(tx)
                # continue
            elif tx_status == 2:
                # transfer to COPO
                msg = "Transferring file to COPO: " + tx["ecs_location"]
                _notify_transfer(tx.get("profile_id"), msg)
                try:
                    get_ecs_file(tx)
                    _notify_transfer(
                        tx.get("profile_id"),
                        f"Download to COPO complete: {os.path.basename(tx['local_path'])}",
                    )
                    # create thumbnail for image file
                    increment_status_counter(tx)
                except PermanentTransferError as e:
                    # Non-retryable S3 failure (e.g. NoSuchKey, NoSuchBucket,
                    # AccessDenied). Mark failed so we don't loop forever.
                    logger.error(f"Permanent transfer failure, marking failed: {e}")
                    mark_failed(tx, reason=str(e), user=user)
                    continue
                except Exception as e:
                    logger.exception(e)
                    logger.error("error downloading from ecs: " + str(e))
                    reset_status_counter(tx, user=user)
                    continue

                # Generate a thumbnail for the file if it's an image
                if tx.get("file_type", "") == "image":
                    create_image_thumbnail(
                        file_name=os.path.basename(tx['local_path']),
                        uploaded_file=tx['local_path'],
                        profile_id=tx.get('profile_id'),
                        local_path=tx['local_path'],
                    )
            elif tx_status == 3:
                increment_status_counter(tx)
                continue
                '''
                if check_gzip(tx):
                    increment_status_counter(tx)
                else:
                    record_error("file not gzipped")
                    reset_status_counter(tx)
                '''
            elif tx_status == 4:
                # insert_message(message="Checking MD5: " + tx["ecs_location"], user=user)
                if True:  # check_md5(tx):
                    if not tx.get("remote_path", ""):
                        logger.log("no ecs location, skipping transfer to ENA")
                        mark_complete(tx)
                        continue
                    else:
                        increment_status_counter(tx)
                else:
                    # Todo - need to do something cleverer here
                    reset_status_counter(tx, user=user)
            elif tx_status == 5:

                # EnaFileTransfer().set_processing(tx["_id"])
                msg = f'Transferring to ENA: {os.path.basename(tx["local_path"])} -> {tx["remote_path"]}'
                _notify_transfer(tx.get("profile_id"), msg)
                to_ena(user_details=ud, tx=tx, user=user)
                """
                logger.log("transferring to ENA: " + tx["local_path"])

                thread = ToENA(tx=tx, user_details=ud, pid=pid)
                thread.start()
                """
                # transfer_to_ena(tx)


def prune_transfer_milestones(now=None):
    # Data file transfer milestones are deleted 
    # 30 days after they are stored
    cutoff = (now or timezone.now()) - timedelta(days=MILESTONE_RETENTION_DAYS)
    deleted, _ = StatusMessage.objects.filter(created__lt=cutoff).delete()
    logger.log(
        f'Deleted {deleted} file transfer milestones older than {MILESTONE_RETENTION_DAYS} days'
    )
    return deleted


def record_error(error):
    logger.error(error)


def increment_status_counter(tx):
    tx["transfer_status"] = tx["transfer_status"] + 1
    tx["last_checked"] = get_datetime()
    tx["status"] = "pending"
    # progress made — reset the transient-failure counter
    tx["failure_count"] = 0
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )


def decrement_status_counter(tx):
    tx["transfer_status"] = tx["transfer_status"] - 1
    tx["last_checked"] = get_datetime()
    tx["status"] = "pending"
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )


def mark_failed(tx, reason="", user=None):
    """Terminal state for records that will never succeed on retry.
    Use this (rather than reset_status_counter) when a PermanentTransferError
    has been raised or the consecutive-failure cap has been hit.

    The record sits in status="failed" until the user resubmits, at which
    point make_transfer_record will reset it to pending.
    """
    tx["transfer_status"] = int(TransferStatus.FAILED)
    tx["last_checked"] = get_datetime()
    tx["status"] = "failed"
    if reason:
        tx["failure_reason"] = reason
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )

    file_name = os.path.basename(tx.get('local_path', '')) or tx.get('local_path', '')

    # Record that the file transfer failed to transfer so that users can
    # see in the notifications popover that they ought to resubmit the file
    record_transfer_milestone(
        tx.get('profile_id'),
        StatusMessage.Event.FAILED,
        tx.get('local_path', ''),
        detail=f'{reason}. Resubmit to retry' if reason else 'Resubmit to retry',
        submission_id=tx.get('submission_id', ''),
    )
    msg = (
        f"Data file transfer failed permanently for {file_name}"
        + (f": {reason}" if reason else "")
        + ". "
        "Please resubmit to retry the transfer."
    )
    _notify_transfer(tx.get("profile_id"), msg, action="error")


# Backwards-compatible alias. Older code paths called mark_error(); funnel them
# through the same terminal handling so the UI sees a single failure state.
def mark_error(tx):
    mark_failed(tx, reason="error")


def mark_complete(tx):
    # tx["transfer_status"] = 0
    tx["last_checked"] = get_datetime()
    tx["status"] = "complete"
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )


def reset_status_counter(tx, user=None):
    # Count consecutive transient failures. If we exceed the cap, mark the
    # record failed rather than spin on it forever. The user can resubmit.
    failure_count = tx.get("failure_count", 0) + 1
    if failure_count >= _MAX_CONSECUTIVE_FAILURES:
        logger.error(
            f"Giving up after {failure_count} failures on {tx['local_path']} "
            f"(transfer_status={tx.get('transfer_status')}); marking failed."
        )
        mark_failed(
            tx,
            reason=f"Exceeded {_MAX_CONSECUTIVE_FAILURES} consecutive failures",
            user=user,
        )
        return

    logger.log(
        f"resetting ({failure_count}/{_MAX_CONSECUTIVE_FAILURES}): " + tx["local_path"]
    )
    # the file is already downloaded to local, so, just restart the transfer for remote location
    if tx["transfer_status"] > 2:
        # this is a new transfer
        tx["transfer_status"] = 3
    # restart the transfer to local
    elif tx["transfer_status"] == 2:
        # this is a new transfer
        tx["transfer_status"] = 1
    tx["last_checked"] = get_datetime()
    tx["status"] = "pending"
    tx["failure_count"] = failure_count
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )


def update_last_checked(tx):
    tx["last_checked"] = get_datetime()
    EnaFileTransfer().get_collection_handle().update_one(
        {"_id": tx["_id"]}, {"$set": tx}
    )


def get_ecs_file(tx):
    file = DataFile().get_collection_handle().find_one({"_id": ObjectId(tx["file_id"])})
    Path(tx["local_path"]).parent.mkdir(parents=True, exist_ok=True)

    # Download to a temp file first, then rename on success.
    # This prevents partial files from being left on disk if the download fails.
    tmp_path = tx["local_path"] + ".tmp"
    profile_id = tx.get("profile_id")
    s3_client = s3()
    total = s3_client.head_object_size(file["bucket_name"], file["file_name"])
    progress = {"bytes": 0, "last_emit": 0.0, "last_pct": -1, "lock": threading.Lock()}

    def _cb(chunk):
        if not profile_id or not total:
            return
        with progress["lock"]:
            progress["bytes"] += chunk
            pct = int(progress["bytes"] * 100 / total)
            now = time.time()
            if pct != progress["last_pct"] and (
                now - progress["last_emit"] >= 1.0 or pct in (0, 100)
            ):
                progress["last_emit"] = now
                progress["last_pct"] = pct
                _notify_copo_download_progress(profile_id, tx["local_path"], pct)

    try:
        s3_client.get_object(
            bucket=file["bucket_name"],
            key=file["file_name"],
            loc=tmp_path,
            callback=_cb,
        )
        os.rename(tmp_path, tx["local_path"])
        if profile_id:
            _notify_copo_download_progress(profile_id, tx["local_path"], 100, done=True)
    except ClientError as e:
        # Clean up partial temp file on failure
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        code = (e.response or {}).get("Error", {}).get("Code", "")
        if code in _NON_RETRYABLE_S3_CODES:
            # Translate known-permanent S3 failures into our dedicated
            # exception so the caller can stop retrying.
            raise PermanentTransferError(
                f"S3 download permanently failed ({code}) for "
                f"{file.get('bucket_name')}/{file.get('file_name')}: {e}"
            ) from e
        raise
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise

    if not file["file_hash"]:
        hash_md5 = hashlib.md5()
        with open(tx["local_path"], "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        calc = hash_md5.hexdigest()
        DataFile().update_file_hash(file["_id"], calc)


def check_file_in_ecs(tx):
    logger.log("checking for file: " + tx["local_path"])
    file = DataFile().get_collection_handle().find_one({"_id": ObjectId(tx["file_id"])})
    return s3().check_s3_bucket_for_files(file["bucket_name"], [file["file_name"]])


def check_gzip(tx):
    logger.log("checking gzip status: " + tx["local_path"])
    with gzip.open(tx["local_path"], 'r') as fh:
        try:
            fh.read(1)
            return True
        except OSError as e:
            logger.error(e)
            return False


def check_md5(tx):
    logger.log("checking md5: " + tx["local_path"])
    file = DataFile().get_collection_handle().find_one({"_id": ObjectId(tx["file_id"])})
    hash_md5 = hashlib.md5()
    with open(tx["local_path"], "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    calc = hash_md5.hexdigest()
    if calc == file["file_hash"]:
        return True
    else:
        logger.log(
            "md5 mismatch, should be: " + file["file_hash"] + ", but got: " + calc
        )
        return False


def get_transfer_status(tx):
    """
    :param ena_transfer_record: ena transfer record
    :return: transfer status
    """
    if tx:
        transfer_status = tx.get("transfer_status", 0)
        is_archived = tx.get("is_archived", False)
        status = tx.get("status", str())
        # terminal failure — record will not progress without user resubmission.
        # Covers the new "failed" status and the legacy "error" / transfer_status==10 pair.
        if status in ("failed", "error") or transfer_status == 10:
            return TransferStatus.FAILED
        # if the file has been uploaded to ENA, the status won't change without regarding to the is_archived flag
        if transfer_status == 5 and status == "ena_complete":
            if is_archived:
                return TransferStatus.ARCHIVE_COMPLETED_VALIDATION_IN_ENA
            else:
                return TransferStatus.COMPLETED_VALIDATION_IN_ENA
        elif transfer_status == 5 and status == "complete":
            if is_archived:
                return TransferStatus.ARCHIVE_TRANSFERRED_TO_ENA
            else:
                return TransferStatus.TRANSFERRED_TO_ENA

        # if the file is archived, then return False
        if is_archived:
            return TransferStatus.ARCHIVE

        if transfer_status == 5 and status == "pending":
            return TransferStatus.TRANSFERRING_TO_ENA
        elif transfer_status > 2:
            return TransferStatus.DOWNLOADED_TO_LOCAL
        elif transfer_status == 2:
            return TransferStatus.DOWNLOADING_TO_LOCAL
        elif transfer_status == 1:
            return TransferStatus.CHECKING_FOR_DOWNLOAD
        elif transfer_status == 0:  # for compatibility with old records
            return TransferStatus.TRANSFERRED_TO_ENA
        else:
            # unknown status
            logger.error(
                f"Unknown transfer status: {transfer_status} for file: {tx['local_path']}"
            )
    else:
        return False


def _resolve_transfer_credentials(tx):
    """Resolve the Webin credentials to upload this transfer record's file under.

    A transfer record only carries a `submission_id` (the SubmissionCollection
    ObjectId), so we fetch that submission and defer to the shared resolver,
    which reads its `submitter` + `credential_source`. Returns the canonical
    credential dict (keys: webin_user, user_token, webin_domain, password), or
    None so the transfer functions fall back to COPO's default env credentials.

    """
    submission_id = tx.get("submission_id")
    if not submission_id:
        # Legacy / orphaned record with no submission — fall back to default.
        return None

    sub = get_submission_handle().find_one({"_id": ObjectId(submission_id)})
    if not sub:
        # The submission has been deleted but the transfer record survived.
        # There's no submitter to attribute the upload to, so fall back to
        # COPO's default account rather than error the record forever.
        logger.log(
            f"_resolve_transfer_credentials: submission {submission_id} not found; "
            f"using COPO default credentials for {tx.get('local_path')}"
        )
        return None

    # resolve_for_submission returns None for legacy submissions with no
    # submitter (intended default-fallback signal), or the user's/COPO-default
    # creds otherwise. We deliberately do NOT swallow errors from here: if a
    # user supplied their own creds and resolution fails, the accountability
    # rule says the record must NOT silently upload under COPO's account — let
    # it propagate so the transfer is reset and retried, not misattributed.
    return credential_resolver.resolve_for_submission(sub, "ena")


def to_ena(user_details, tx, user=None):
    profile_id = tx.get('profile_id', '')
    submission_id = tx.get('submission_id', '')
    kwargs = dict(profile_id=profile_id, submission_id=submission_id)
    creds = _resolve_transfer_credentials(tx)

    if creds:
        kwargs["webin_user"] = creds.get("webin_user")
        kwargs["webin_password"] = creds.get("password")

    # `failure_count` resets when a stage succeeds so,
    # it is used to count failed uploads files to ENA
    attempt = tx.get('failure_count', 0) + 1
    if attempt == 1:
        # Record that the transfer has started in the notifications popover
        record_transfer_milestone(
            profile_id,
            StatusMessage.Event.STARTED,
            tx['local_path'],
            submission_id=submission_id,
        )
    else:
        # Record that the transfer milestone has resumed in the notifications popover
        record_transfer_milestone(
            profile_id,
            StatusMessage.Event.RESUMED,
            tx['local_path'],
            detail=f'attempt {attempt}',
            submission_id=submission_id,
        )

    result = transfer_to_ena(
        tx["remote_path"],
        [tx["local_path"]],
        **kwargs,
    )
    if not result:
        reset_status_counter(tx, user=user)
        return

    # Mark file transfer as complete
    mark_complete(tx)  # Check if active tasks can be marked false

    # Record that the data file transfer has been 
    # completed in the notifications popover
    record_transfer_milestone(
        profile_id,
        StatusMessage.Event.COMPLETED,
        tx['local_path'],
        submission_id=submission_id,
    )

    transfers = (
        EnaFileTransfer().get_collection_handle().find({"profile_id": tx["profile_id"]})
    )
    complete = True
    # if os.path.exists(self.tx["local_path"]):
    # logger.log("deleting file after check")
    # os.remove(self.tx["local_path"])  #don't remove file as need resubmission
    for t in transfers:
        if not t["status"] == "complete":
            complete = False
            break
    if complete == True:
        user_details.active_task = False
        user_details.save()


def housekeep_local_uploads():
    """
    Housekeeping local uploads
    """
    # delete all files in local_uploads older than 30 days
    time = datetime.now() - timedelta(days=settings.LOCAL_UPLOAD_HOUSEKEEPING_DAYS)
    ena_files = EnaFileTransfer().execute_query(
        {
            # "$or": [
            # {"status": "complete", "remote_path": ""},
            # {"status": "complete", "remote_path": {"$exists": False}},
            # {"status": "ena_complete", "remote_path": {"$exists": True, "$ne": ""}},  #"ena_complele" is an obsolete status
            # ],
            'status': {"$in": ["complete", "ena_complete"]},
            "last_checked": {"$lt": time},
            "is_archived": {"$ne": True},
        }
    )
    if ena_files:
        for ena_file in ena_files:
            try:
                logger.debug(f"Deleting file: {ena_file['local_path']}")
                if os.path.exists(ena_file["local_path"]):
                    os.remove(ena_file["local_path"])
            except Exception as e:
                logger.error(f"Error deleting file {ena_file['local_path']}: {e}")
        # delete ena_file records
        EnaFileTransfer().get_collection_handle().update_many(
            {"_id": {"$in": [ena_file["_id"] for ena_file in ena_files]}},
            {"$set": {"is_archived": True, "last_checked": get_datetime()}},
        )


def remove_transfer_record(file_ids=list(), profile_id=None):
    """
    Remove transfer records for given file ids
    """
    if not file_ids:
        return
    EnaFileTransfer().get_collection_handle().delete_many(
        {
            "file_id": {"$in": file_ids},
            "profile_id": profile_id,
            "deleted": get_not_deleted_flag(),
        }
    )
    logger.debug(f"Removed transfer records for file ids: {file_ids}")


# --- File transfers to ENA ---


def run_ena_aspera_command(
    sources,
    destination,
    password,
    port=ENA_ASPERA_PORT,
    timeout=ENA_UPLOAD_TIMEOUT_SECONDS,
    **kwargs,
):
    return aspera.run_aspera_command(
        sources, destination, password, port=port, timeout=timeout, **kwargs
    )


def transfer_to_ena(remote_path, file_paths=list(), **kwargs):
    if not file_paths:
        return True

    submission_id = kwargs.get("submission_id", str())
    profile_id = kwargs.get("profile_id", str())
    # Per-user Webin credentials resolved by the caller (from the submission's
    # submitter). None => the transfer functions fall back to COPO's env creds.
    webin_user = kwargs.get("webin_user")
    webin_password = kwargs.get("webin_password")

    message = f'Commencing transfer of {" ".join(file_paths)} data files to ENA. Progress will be reported.'
    logger.submission(message, submission_id=submission_id)

    # Try Aspera first, fall back to FTP if it fails
    if _transfer_via_aspera(
        remote_path,
        file_paths,
        submission_id,
        profile_id,
        webin_user=webin_user,
        webin_password=webin_password,
    ):
        return True

    _notify_transfer_method(
        "FTP", "Aspera unavailable, falling back to FTP", profile_id
    )
    logger.submission(
        f'Aspera failed, falling back to FTP for {" ".join(file_paths)}',
        submission_id=submission_id,
        level=Loglvl.WARNING,
    )

    if _transfer_via_ftp(
        remote_path,
        file_paths,
        submission_id,
        profile_id,
        webin_user=webin_user,
        webin_password=webin_password,
    ):
        return True

    logger.submission(
        f'{" ".join(file_paths)} was not uploaded to ENA via Aspera or FTP',
        submission_id=submission_id,
        level=Loglvl.ERROR,
    )
    _notify_transfer_method(
        "FTP", f'All transfer methods failed for {" ".join(file_paths)}', profile_id
    )
    return False


# -- Deprecated: kept for reference, not used --
'''
def transfer_to_ena_old(
    webin_user, pass_word, remote_path, file_paths=list(), **kwargs
):
    """
    function transfers files to ENA using Aspera CLI
    :param webin_user:
    :param pass_word:
    :param remote_path:
    :param file_paths:
    :param kwargs:
    :return:
    """

    submission_id = kwargs.get("submission_id", str())
    # transfer_queue_id = kwargs.get("transfer_queue_id", str())  # set to True to enable status reporting  deprecated
    report_status = kwargs.get(
        "report_status", False
    )  # if status message should be sent via channels layer

    submission_collection_handle = get_submission_handle()
    # transfer_collection_handle = get_file_transfer_queue_handle() deprecated

    if not file_paths:
        return True

    message = f'Commencing transfer of {len(file_paths)} data files to ENA. Progress will be reported.'
    logger.submission(message, submission_id)

    # resource_path = os.path.join(BASE_DIR, REPOSITORIES.get('ASPERA', dict()).get('resource_path', str()))
    # os.chdir(resource_path)

    return_code, output = run_ena_aspera_command(
        file_paths,
        f'{webin_user}:{remote_path}',
        pass_word,
        rate_limit='50M',
        options=['--policy=fair'],
        timeout=None,
    )
    if return_code != 0:
        message = (
            '[Submission: '
            + submission_id
            + '] '
            + f'File transfer error (rc={return_code}): {output}'
        )
        logger.log(message, level=Loglvl.ERROR, type=Logtype.FILE)
        raise RuntimeError(message)

    message = (
        '[Submission: '
        + submission_id
        + '] '
        + "Transfer to remote location "
        + remote_path
        + " completed."
    )
    logger.log(message, level=Loglvl.INFO, type=Logtype.FILE)
    return True
'''

'''
def get_ena_remote_files(user_token=str(), pass_word=str()):
    """
    function returns unsubmitted files in ENA's Dropbox
    :param user_token:
    :param pass_word:
    :return:
    """

    headers = {
        'accept': '*/*',
    }

    params = (
        ('format', 'json'),
        ('max-results', '50000'),
    )

    try:
        response = requests.get(f'https://{settings.ENA_URL_HOSTNAME}/ena/submit/report/unsubmitted-files', headers=headers,
                                params=params, auth=(user_token, pass_word))
    except Exception as e:
        log_general_error('API call error ' + str(e))
        return list()

    if not response.status_code == 200:
        return list()

    return response.json()
'''

"""
def transfer_to_ena_deleted(tx):
    # transfer_to_ena(webin_user, pass_word, remote_path, file_paths=list(), **kwargs):
    ena_service = get_env('ENA_SERVICE')
    pass_word = get_env('WEBIN_USER_PASSWORD')
    user_token = get_env('WEBIN_USER').split("@")[0]
    webin_user = get_env('WEBIN_USER')
    webin_domain = get_env('WEBIN_USER').split("@")[1]
    # logger.log("transferring file: " + tx["file_id"])
    kwargs = dict()
    try:
        logger.log("doing transfer")
        to_ena(webin_user, pass_word, tx["remote_path"], [tx["local_path"]], **kwargs)
        logger.log("deleting file")
        if os.path.exists(tx["local_path"]):
            logger.log("deleting file after check")
            os.remove(tx["local_path"])
    except Exception as e:
        log.exception(e)
        record_error("error transferring to ENA: " + str(e))
        reset_status_counter(tx)
"""
