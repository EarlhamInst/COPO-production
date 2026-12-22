import logging

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError
from django.conf import settings as s
from django_tools.middlewares.threadlocal import get_current_request

from common.dal.copo_da import DataFileChecksum, EnaFileTransfer
from common.schemas.utils.data_utils import render_html_list
from common.utils.helpers import get_env
from common.utils.logger import logger
from common.utils.notifications import notify_read_status
from src.apps.copo_file.utils.CopoFiles import delete_image_thumbnail


class S3Connection:
    """
    Class to handle interactions with ECS cloud storage via s3 service
    """

    def __init__(self, profile_id=str(), subcomponent=None):
        self.profile_id = profile_id
        self.ecs_access_key_id = get_env('ECS_ACCESS_KEY_ID')
        self.ecs_secret_key = get_env('ECS_SECRET_KEY')
        self.ecs_endpoint = get_env('ECS_ENDPOINT')
        self.ecs_endpoint_external = get_env('ECS_ENDPOINT_EXTERNAL')

        self.expiration = 60 * 60 * 24
        self.path = '/'
        boto3.set_stream_logger(name='', level=logging.WARNING, format_string=None)
        self.s3_client = boto3.client(
            's3',
            endpoint_url=self.ecs_endpoint,
            verify=False,
            config=Config(
                signature_version='s3v4',
                connect_timeout=120,
                read_timeout=240,
                retries={"max_attempts": 10},
                s3={'addressing_style': "path"},
            ),
            aws_access_key_id=self.ecs_access_key_id,
            aws_secret_access_key=self.ecs_secret_key,
        )

        self.s3_client_external = boto3.client(
            's3',
            endpoint_url=self.ecs_endpoint_external,
            verify=False,
            config=Config(
                signature_version='s3v4',
                connect_timeout=120,
                read_timeout=240,
                retries={"max_attempts": 10},
                s3={'addressing_style': "path"},
            ),
            aws_access_key_id=self.ecs_access_key_id,
            aws_secret_access_key=self.ecs_secret_key,
        )
        # self.transport_params = {'client': self.s3_client}
        logger.debug(msg=f"endpoint: {self.ecs_endpoint}")

    def list_buckets(self):
        response = self.s3_client.list_buckets()
        logger.debug(msg=response['Buckets'])
        return response["Buckets"]

    '''
    def list_objects(self, bucket):
        try:
            response = self.s3_client.list_objects(Bucket=bucket)
        except Exception as e:
            Logger().exception(e)
            return False
        try:
            contents = response["Contents"]
        except KeyError as e:
            # empty buckets have no 'Contents' fields
            return list()
        return contents
    '''

    def list_objects(self, bucket):
        return self._get_all_s3_objects(Bucket=bucket)

    def _get_all_s3_objects(self, **base_kwargs):
        continuation_token = None
        result = []
        while True:
            list_kwargs = dict(MaxKeys=1000, **base_kwargs)
            if continuation_token:
                list_kwargs['ContinuationToken'] = continuation_token

            try:
                response = self.s3_client.list_objects_v2(**list_kwargs)
            except Exception as e:
                logger.exception(e)
                return False
            try:
                contents = response["Contents"]
                result.extend(contents)
            except KeyError as e:
                # empty buckets have no 'Contents' fields
                return list()
            if not response.get('IsTruncated'):  # At the end of the list?
                return result
            continuation_token = response.get('NextContinuationToken')

    def get_object(self, bucket, key, loc, callback=None):
        logger.log("Transferring file to: " + loc)
        KB = 1024
        MB = KB * KB
        config = TransferConfig(
            multipart_threshold=100 * MB,
            multipart_chunksize=64 * MB,
            io_chunksize=1 * MB,
            max_concurrency=3,
            use_threads=True,
        )
        with open(loc, 'wb') as data:
            self.s3_client.download_fileobj(
                Bucket=bucket, Key=key, Fileobj=data, Config=config, Callback=callback
            )

        logger.log("transfer complete: " + loc)

    def head_object_size(self, bucket, key):
        try:
            resp = self.s3_client.head_object(Bucket=bucket, Key=key)
            return int(resp.get("ContentLength", 0))
        except Exception:
            return 0

    def get_presigned_url(self, bucket, key, expires_seconds=7 * 24 * 60 * 60):
        '''
        Create a pre-signed url for uploading a single file to the s3 ECS
        :param bucket: name of the bucket to which the object should be uploaded
        :param key: name of the file
        :param expires_seconds: how long until the url expires, default 7 days (AWS SigV4 maximum)
        :return:
        '''
        try:
            response = self.s3_client_external.generate_presigned_url(
                'put_object',
                Params={'Bucket': bucket, 'Key': key},
                ExpiresIn=expires_seconds,
            )
            # response = response.replace("http://", "https://")
        except Exception as e:
            logger.exception(e)
            response = e

        return response

    def check_for_s3_bucket(self, uid):
        '''
        Check for the existence of an s3 bucket
        :param uid: the name of the bucket
        :return: True if exists, False if not
        '''
        try:
            response = self.s3_client.list_buckets()
            bucket_list = response['Buckets']
            for bucket in bucket_list:
                if bucket["Name"] == uid:
                    return True
            return False
        except (EndpointConnectionError, BotoCoreError, ClientError) as e:
            logger.exception(f'Error checking S3 buckets for uid {uid}: {str(e)}')
            return False
        except Exception as e:
            logger.exception(e)
            return False

    def make_s3_bucket(self, bucket_name):
        '''
        make an s3 bucks
        :param bucket_name: name of bucket to make
        :return: the bucket
        '''
        try:
            response = self.s3_client.create_bucket(Bucket=str(bucket_name))
            return response
        except (EndpointConnectionError, BotoCoreError, ClientError) as e:
            logger.exception(f"Failed to create S3 bucket '{bucket_name}': {e}")
            return None
        except Exception as e:
            logger.exception(e)
            #  response = "error"
            #  print(e)
            # return bucket_name
            return None

    def check_s3_bucket_for_files(
        self, bucket_name, file_list, just_return_etags=False
    ):
        '''
        Checks bucket_name for files supplied in file_list
        :param bucket_name: name of the s3 bucket to search
        :param file_list: list of files to look for
        :return: a list containing the names of files _not_ found
        '''
        msg = ""
        try:
            profile_id = get_current_request().session["profile_id"]
        except AttributeError:
            profile_id = "xxxx"

        # channels_group_name = "read_status_" + profile_id
        try:
            missing_files = list()
            etags = dict()
            # get objects in the supplied bucket name
            bucket_files = self.list_objects(bucket=bucket_name)

            if not bucket_files:
                # msg = "Bucket not found: " + bucket_name
                msg = (
                    "No data files were found in COPO.<br>"
                    "To upload them, use the <strong>Data files</strong> button "
                    "for the relevant profile on the <strong>Work Profiles</strong> page or "
                    "click the <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i> "
                    "file icon in the top navigation bar."
                )
                notify_read_status(
                    data={"profile_id": profile_id},
                    msg=msg,
                    action="info",
                    html_id="sample_info",
                )
                # Empty dict (not False) keeps the return type consistent with
                # the success path so callers that do `etags, _ = ...; etags.get(...)`
                # don't crash with AttributeError on the failure path. Empty dict
                # is still falsy for callers that do `if not result: ...`.
                return dict(), msg

            for f in file_list:

                # if found, iterate list of given files to see if each if present in the bucket
                files = f.split(",")
                for file in files:
                    found_flag = 0
                    print("Looking for", file)
                    file = file.strip()
                    if not file:
                        continue
                    notify_read_status(
                        data={"profile_id": profile_id},
                        msg="Searching for: " + file,
                        action="info",
                        html_id="sample_info",
                    )
                    # time.sleep(2)
                    for bucket_file in bucket_files:

                        if file == bucket_file["Key"]:
                            print("Found", bucket_file["Key"])
                            found_flag = 1
                            etag = bucket_file["ETag"]
                            etag = etag.replace('"', '')
                            etags[file] = etag
                            break
                    if not found_flag:
                        # if a file is not found it should be recorded as such
                        missing_files.append(file)
            if not just_return_etags and len(missing_files) > 0:
                # report missing files
                missing_files_html = [f'<strong>{f}</strong>' for f in missing_files]
                msg = (
                    f"Data files missing: {render_html_list(missing_files_html)}"
                    "To upload them, use the <strong>Data files</strong> button "
                    "for the relevant profile on the <strong>Work profiles</strong> page or "
                    "click the <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i>  "
                    "file icon in the top navigation bar."
                )

                notify_read_status(
                    data={"profile_id": profile_id},
                    msg=msg,
                    action="error",
                    html_id="sample_info",
                )

                # return false to halt execution
                return False, msg
            else:
                return etags, ''

        except KeyError as e:
            # msg = "Key Error occurred...cannot find key: " + str(e)
            msg = f'A required piece of information, {e}, could not be found. Please contact support.'

            notify_read_status(
                data={"profile_id": profile_id},
                msg=msg,
                action="info",
                html_id="sample_info",
            )

            return dict(), msg
        except Exception as e:
            logger.exception(e)
            notify_read_status(
                data={"profile_id": profile_id},
                msg="An error has occurred: " + str(e),
                action="info",
                html_id="sample_info",
            )
            raise e

    def validate_and_delete(self, target_id=str(), target_ids=list()):
        from common.repositories.ena.upload.file_transfer import (
            TransferStatus,
            get_transfer_status,
        )

        bucket_name = self.profile_id

        filestatus_map = EnaFileTransfer().get_transfer_status_by_ecs_path(
            ecs_locations=[f"{bucket_name}/{key}" for key in target_ids]
        )
        file_not_deleted = []
        status = False
        for key in target_ids:
            # ok to delete the file if there is no need to transfer to ENA
            enaFile = filestatus_map.get(f"{bucket_name}/{key}")
            file_transfer_status = get_transfer_status(enaFile) if enaFile else None

            if (
                not enaFile
                or (
                    file_transfer_status is not None
                    and file_transfer_status >= TransferStatus.DOWNLOADED_TO_LOCAL
                )
                or file_transfer_status
                in [
                    TransferStatus.ARCHIVE_TRANSFERRED_TO_ENA,
                    TransferStatus.ARCHIVE_COMPLETED_VALIDATION_IN_ENA,
                ]
            ):
                status = True
                self.s3_client.delete_object(Bucket=bucket_name, Key=key)
                DataFileChecksum().remove(bucket_name, [key])

                # Clean up thumbnail images from disk for image file types
                delete_image_thumbnail(key, self.profile_id)
            else:
                file_not_deleted.append(key)

        if status:
            file_not_deleted_html = [f'<strong>{f}</strong>' for f in file_not_deleted]
            return dict(
                status="success",
                message="Files have been deleted "
                + (
                    "except the following that are currently in use: "
                    + f"{render_html_list(file_not_deleted_html)}"
                    if file_not_deleted
                    else ""
                ),
            )
        else:
            return dict(
                status="failure",
                message="No files have been deleted because all selected files are in use.",
            )
