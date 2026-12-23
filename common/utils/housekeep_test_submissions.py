# Delete test submissions made by local, demo and dev
# instances of COPO after the days set by
# `RECORD_RETENTION_DAYS` have passed.

import ftplib
import os
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from django.conf import settings

from common.dal.collections import TEST_ENVIRONMENT_CLEANUP_COLLECTIONS
from common.dal.mongo_util import get_collection_ref
from common.repositories.ena.upload import webin_upload_area
from common.utils.helpers import get_env
from common.utils.logger import logger


def delete_test_status_messages(cutoff):
    # Data file transfer milestones are recorded in PostgreSQL
    # so they are remove from it
    from src.apps.copo_core.models import StatusMessage

    profile_ids = [
        str(p['_id']) for p in get_collection_ref('Profiles').find({}, {'_id': 1})
    ]
    old = StatusMessage.objects.filter(created__lt=cutoff)
    orphaned = StatusMessage.objects.filter(profile_id__isnull=False).exclude(
        profile_id__in=profile_ids
    )
    deleted, _ = (old | orphaned).delete()
    return {'deleted': deleted}


def housekeep_test_submissions(now=None):
    '''
    - Data files uploaded to test environments
      are deleted after the specified retention
      period set by  `REPOSITORY_UPLOAD_RETENTION_HOURS`

    - Records in MongoDB database are also removed after
      `RECORD_RETENTION_DAYS` or never if it is `None`
    '''
    if not settings.IS_TEST_ENVIRONMENT:
        logger.debug('Test submissions are not deleted on non-test instances')
        return {}

    now = now or datetime.now(timezone.utc)
    upload_cutoff = now - timedelta(hours=settings.REPOSITORY_UPLOAD_RETENTION_HOURS)
    record_cutoff = _record_cutoff(now)

    # Uploads and submission drafts whose records are deleted in this run
    # are deleted since they no longer can be matched to the current instance
    expiring = _expiring_submission_ids(record_cutoff) if record_cutoff else set()
    results = {}

    for repository in settings.REPOSITORY_LABELS:
        clean_up = REPOSITORY_CLEAN_UPS.get(repository)
        if not clean_up:
            continue
        try:
            results[repository] = clean_up(upload_cutoff, expiring)
        except Exception as e:
            logger.error(f'Could not delete {repository} test submissions: {e}')
            results[repository] = {'error': str(e)}

    if record_cutoff:
        results['copo'] = delete_copo_test_records(record_cutoff)
        results['status_messages'] = delete_test_status_messages(record_cutoff)
    else:
        results['copo'] = {'skipped': 'records are kept on this instance'}
    logger.log(f'Deleted test submissions: {results}')
    return results


def _record_cutoff(now):
    # Records created before this time are deleted.
    # Records regarded as `None` are retained.
    days = settings.RECORD_RETENTION_DAYS

    if days is None:
        return None

    if days < 1:
        logger.error(
            f'`RECORD_RETENTION_DAYS` is {days}: it must be at '
            'least 1 day so no records are deleted'
        )
        return None

    return now - timedelta(days=days)


# -- Submissions --


def _expiring_submission_ids(cutoff):
    # Returns IDs of the current test instance's submissions that will be deleted.
    # The uploads or drafts of the test submissions will be deleted.

    names = [name for name, *_ in TEST_ENVIRONMENT_CLEANUP_COLLECTIONS]
    if 'SubmissionCollection' not in names:
        return set()

    from common.dal.submission_da import Submission

    found = (
        Submission()
        .get_collection_handle()
        .find({'date_created': {'$lt': cutoff}}, {'_id': 1})
    )
    return {str(s['_id']) for s in found}


# -- Repository: ENA --


def _own_submission_ids(names):
    # Identify which project environment the submissions belong to by their submission
    # IDs so that only the current instance's submissions are considered.
    from common.dal.submission_da import Submission

    ids = [ObjectId(n) for n in names if ObjectId.is_valid(n) and len(n) == 24]
    found = Submission().get_collection_handle().find({'_id': {'$in': ids}}, {'_id': 1})
    return {str(s['_id']) for s in found}


def delete_ena_test_uploads(cutoff, expiring=frozenset()):
    '''Delete data files uploaded to ENA's upload area for test
       submissions before the cutoff time.

    - `webin-cli-test/<context>/<name>/` path relates to Webin-CLI's
       upload area for `-test` submissions

    - `<submission_id>/` path contains files of the current instance's
      submissions
    '''
    if 'wwwdev' not in (get_env('ENA_SERVICE') or ''):
        return {'skipped': 'ENA_SERVICE is not ENA test service'}

    from common.repositories.ena.submission import pass_word, user_token

    ftp = webin_upload_area.connect(user_token, pass_word)

    try:
        folders = [
            folder
            for context in webin_upload_area.list_folder(
                ftp, webin_upload_area.WEBIN_CLI_TEST_FOLDER
            )
            for folder in webin_upload_area.list_folder(ftp, context)
        ]
        folders += sorted(_own_submission_ids(ftp.nlst()))

        deleted, kept, files = [], [], 0
        for folder in folders:
            newest = webin_upload_area.newest_modified_time(ftp, folder)
            if newest and newest >= cutoff and folder not in expiring:
                kept.append(folder)  # a test submission from the last 24 hours
                continue
            try:
                files += webin_upload_area.delete_tree(ftp, folder)
                deleted.append(folder)
            except ftplib.error_perm as e:
                logger.error(f'Could not delete {folder} from ENA upload area: {e}')
        return {'deleted': deleted, 'files': files, 'kept': kept}
    finally:
        webin_upload_area.close(ftp)


# -- Repository: Zenodo --


def _own_zenodo_deposition_ids():
    # Obtain the deposition IDs from Zenodo that are saved on
    # the current instance's submissions mapped to the ID
    # of its submission
    from common.dal.submission_da import Submission

    found = (
        Submission()
        .get_collection_handle()
        .find({'repository': 'zenodo'}, {'accessions.study.deposition_id': 1})
    )
    return {
        str(study['deposition_id']): str(submission['_id'])
        for submission in found
        for study in (submission.get('accessions') or {}).get('study', [])
        if study.get('deposition_id')
    }


def delete_zenodo_test_drafts(cutoff, expiring=frozenset()):
    '''Delete the current instance's unpublished Zenodo sandbox
    drafts that were created before the cutoff time

    NB: Zenodo does not allow published records to be deleted through
    the API (even on the sandbox instance) so those are counted
    but are not deleted.
    '''
    if 'sandbox.zenodo.org' not in (get_env('ZENODOURL') or ''):
        return {'skipped': 'ZENODOURL is not the Zenodo sandbox'}

    from common.repositories.zenodo.client import (
        ZenodoClient,
    )

    client = ZenodoClient()

    # List each page first
    depositions, page = [], 1
    while batch := client.do_get(
        '/deposit/depositions', url_params={'size': 100, 'page': page}
    ):
        depositions += batch
        page += 1

    own_ids = _own_zenodo_deposition_ids()
    deleted, kept, published = [], [], 0

    for deposition in depositions:
        if str(deposition['id']) not in own_ids:
            continue  # made by another COPO instance
        if deposition.get('submitted') or deposition.get('state') != 'unsubmitted':
            published += 1
            continue
        created = datetime.fromisoformat(deposition['created'])
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        if created >= cutoff and own_ids[str(deposition['id'])] not in expiring:
            kept.append(deposition['id'])
            continue
        client.do_delete(f"/deposit/depositions/{deposition['id']}")
        deleted.append(deposition['id'])
    return {'deleted': deleted, 'kept': kept, 'published_left': published}


# -- Repository clean-ups --

REPOSITORY_CLEAN_UPS = {
    'ena': delete_ena_test_uploads,
    'zenodo': delete_zenodo_test_drafts,
}


# -- COPO --


def delete_copo_test_records(cutoff):
    '''Delete records created before the cutoff time
    from `TEST_ENVIRONMENT_CLEANUP_COLLECTIONS`.

    Each entry is in the format, (collection name, date field) or
    (collection name, date field, profile field).

    Records without the date field are not matched by the date
    query; they are matched by the profile field instead.

    With a profile field, records whose profile no longer exists are
    deleted as well so that they are not left behind when
    their profile is deleted.
    '''
    if not TEST_ENVIRONMENT_CLEANUP_COLLECTIONS:
        return {'skipped': 'no collections configured yet'}

    deleted = {}

    for name, date_field, *profile_field in TEST_ENVIRONMENT_CLEANUP_COLLECTIONS:
        queries = [{date_field: {'$lt': cutoff}}]
        if profile_field:
            profile_ids = [
                str(p['_id'])
                for p in get_collection_ref('Profiles').find({}, {'_id': 1})
            ]
            queries.append({profile_field[0]: {'$exists': True, '$nin': profile_ids}})

        collection = get_collection_ref(name)
        count = 0
        for query in queries:
            if name == 'EnaFileTransferCollection':
                _delete_local_files(collection.find(query, {'local_path': 1}))
            count += collection.delete_many(query).deleted_count
        deleted[name] = count
    return {'deleted': deleted, 'total': sum(deleted.values())}


def _delete_local_files(transfers):
    '''Delete local copies of data files whose transfer records are being deleted.

    The `housekeep_local_uploads` Celery task already finds copies of
    local data files through these records so, this function facilitates the deletion
    of them inside the `LOCAL_UPLOAD_PATH` directory only.
    '''
    upload_folder = os.path.realpath(settings.LOCAL_UPLOAD_PATH)

    for transfer in transfers:
        path = os.path.realpath(transfer.get('local_path') or '')
        if not path.startswith(upload_folder + os.sep) or not os.path.isfile(path):
            continue
        try:
            os.remove(path)
        except OSError as e:
            logger.error(f'Could not delete local file upload {path}: {e}')
