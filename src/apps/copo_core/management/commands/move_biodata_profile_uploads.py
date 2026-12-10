'''Move data files uploaded under Biodata profiles into their component's data file upload folder.

Biodata components (reads, single-cell, images etc) used to save data files
directly under the profile's folder using the path,
`local_uploads/<profile_id>/<file name>`.

Now, they will be saved under the component's `upload_folder`, as reads
under ERGA/ASG/DTOL profiles already do using the path,
`local_uploads/<profile_id>/<upload_folder>/<file name>`

For each data file uploaded under a Biodata profile, this command will:
  1. Moves the data file on disk if it is still there, since the
     Celery housekeeping task deletes data files a couple of days after
     they have been transferred. They are downloaded again from
     S3 to the new path when they are next needed),
  2. Updates `file_location` field in MongoDB `DataFileCollection`
  3. Updates `local_path` in `EnaFileTransferCollection` which is
     looked up by `file_location`.

Files whose transfer is in progress are skipped. This Django command should be
run again later for them.

Usage:
    $ python manage.py move_biodata_profile_uploads --dry-run   # Shows what would change
    $ python manage.py move_biodata_profile_uploads
'''

import os
import shutil
from os.path import dirname, join

from django.conf import settings
from django.core.management import BaseCommand

from common.dal.copo_da import DataFile, EnaFileTransfer
from src.apps.copo_single_cell_submission.utils.da import Singlecell
from src.apps.copo_single_cell_submission.utils.upload_paths import get_upload_folders

MOVE = 'move'
SKIP = 'skip'


def plan_moves(datafiles, schema_by_study, upload_folders, local_upload_path):
    '''Decide what to do with each data file.

    datafiles:        DataFile records (_id, profile_id, study_id, file_location)
    schema_by_study:  {(profile_id, study_id): schema_name} from Singlecell records
    upload_folders:   {schema_name: upload_folder} from Component records
    local_upload_path: settings.LOCAL_UPLOAD_PATH

    Returns a list of {'action', 'datafile', 'old', 'new', 'reason'}. Data files
    that are not Biodata files, or are already in their folder, are left out.
    '''
    used_locations = {d.get('file_location') for d in datafiles}
    plans = []
    for datafile in datafiles:
        profile_id = datafile.get('profile_id', '')
        schema_name = schema_by_study.get((profile_id, datafile.get('study_id', '')))
        if not schema_name:
            continue  # Not a Biodata (single-cell based) data file

        old = datafile.get('file_location', '')
        plan = {
            'action': SKIP,
            'datafile': datafile,
            'old': old,
            'new': '',
            'reason': '',
        }
        plans.append(plan)

        upload_folder = upload_folders.get(schema_name)
        if not upload_folder:
            plan['reason'] = f"no upload folder is set for schema '{schema_name}'"
            continue

        profile_folder = join(local_upload_path, profile_id)
        new = join(profile_folder, upload_folder, os.path.basename(old))
        plan['new'] = new
        if old == new:
            plans.pop()  # Already moved
            continue
        if dirname(old) != profile_folder:
            plan['reason'] = f'not directly under {profile_folder}'
            continue
        if new in used_locations:
            plan['reason'] = 'another data file record already uses the new path'
            continue

        plan['action'] = MOVE
    return plans


class Command(BaseCommand):
    help = "Move Biodata data files into their component's upload folder"

    def add_arguments(self, parser):
        parser.add_argument(
            '--dry-run',
            action='store_true',
            help='Show what would change without changing anything',
        )

    def handle(self, *args, **options):
        dry_run = options['dry_run']

        # Studies of every schema's records collection
        schema_by_study = {
            (r.get('profile_id', ''), r.get('study_id', '')): r.get('schema_name', '')
            for records in Singlecell.all_collections()
            for r in records.get_collection_handle().find(
                {}, {'profile_id': 1, 'study_id': 1, 'schema_name': 1}
            )
        }
        profile_ids = list({profile_id for profile_id, _ in schema_by_study})
        datafiles = list(
            DataFile()
            .get_collection_handle()
            .find(
                {'profile_id': {'$in': profile_ids}},
                {'profile_id': 1, 'study_id': 1, 'file_location': 1, 'file_name': 1},
            )
        )

        plans = plan_moves(
            datafiles, schema_by_study, get_upload_folders(), settings.LOCAL_UPLOAD_PATH
        )
        self._skip_files_being_transferred(plans)

        moved = skipped = failed = 0
        for plan in plans:
            if plan['action'] == SKIP:
                skipped += 1
                self.stdout.write(
                    self.style.WARNING(f"SKIP  {plan['old']}: {plan['reason']}")
                )
                continue

            self.stdout.write(f"MOVE  {plan['old']} -> {plan['new']}")
            if dry_run:
                moved += 1
                continue
            try:
                self._move(plan)
                moved += 1
            except (
                Exception
            ) as e:  # noqa: BLE001 - report and carry on with the other files
                failed += 1
                self.stdout.write(self.style.ERROR(f"FAIL  {plan['old']}: {e}"))

        prefix = '[dry run] would move' if dry_run else 'Moved'
        self.stdout.write(
            self.style.SUCCESS(f'{prefix} {moved}, skipped {skipped}, failed {failed}')
        )

    def _skip_files_being_transferred(self, plans):
        old_paths = [plan['old'] for plan in plans if plan['action'] == MOVE]
        in_progress = {
            tx['local_path']
            for tx in EnaFileTransfer()
            .get_collection_handle()
            .find(
                {'local_path': {'$in': old_paths}, 'status': 'processing'},
                {'local_path': 1},
            )
        }
        for plan in plans:
            if plan['action'] != MOVE:
                continue
            if plan['old'] in in_progress or os.path.exists(plan['old'] + '.tmp'):
                plan['action'] = SKIP
                plan['reason'] = 'transfer in progress; run this command again later'

    def _move(self, plan):
        old, new = plan['old'], plan['new']
        moved_on_disk = False
        if os.path.exists(old):
            if os.path.exists(new):
                raise FileExistsError(f'{new} already exists on disk')
            os.makedirs(dirname(new), exist_ok=True)
            shutil.move(old, new)
            moved_on_disk = True
        try:
            DataFile().get_collection_handle().update_one(
                {'_id': plan['datafile']['_id']}, {'$set': {'file_location': new}}
            )
            EnaFileTransfer().get_collection_handle().update_many(
                {'local_path': old}, {'$set': {'local_path': new}}
            )
        except Exception:
            # Keep disk and database in step
            DataFile().get_collection_handle().update_one(
                {'_id': plan['datafile']['_id']}, {'$set': {'file_location': old}}
            )
            if moved_on_disk:
                shutil.move(new, old)
            raise
