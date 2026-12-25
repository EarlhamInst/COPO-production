'''Test data for the Tree of Life (ToL) profile tests. They cover the scenarios 
which use ERGA profiles (as well as ASG and DTOL).

Samples and sample approvals are only created for associated profile types that the
tests add themselves and that only the browser test user belongs to. Everyone 
in a profile's associated types is emailed about a sample submission so 
fictional sample managers are used in tests to be emailed.
'''

import os
import random
import string
import uuid
from datetime import datetime

import openpyxl

from test.playwright.config.settings import TEST_USER_USERNAME
from test.playwright.e2e.utils.helpers import (
    delete_data_files,
    delete_profile_by_title,
    insert_profile,
    query_django_shell,
    run_django_shell,
    upload_data_files,
)

TEST_FILES_DIR = os.path.normpath(
    os.path.join(os.path.dirname(__file__), '..', '..', '..', 'test_files')
)
ERGA_MANIFEST = os.path.join(TEST_FILES_DIR, 'ERGA_SAMPLE_MANIFEST_success_ei.xlsx')

DESCRIPTION = 'A description that is at least twenty characters long.'
PERMIT_FILE_NAME = 'playwright_permit.pdf'
SAMPLES_PER_MANIFEST = 2
# A PNG image of one pixel
IMAGE_BASE64 = (
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk'
    'YPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=='
)


class ErgaManifest:
    '''Writes manifests for one set of samples whose IDs are new in every run.

    COPO finds the samples to update by their tube ID in *all* profiles and
    refuses a manifest whose IDs another profile already uses. Fixed IDs
    would therefore clash with samples that anyone else uploaded.
    '''

    def __init__(self, directory):
        self.directory = directory
        # In the formats that COPO checks: FluidX tube IDs and ERGA specimen IDs
        tube_number = random.randrange(10**7)
        collector = ''.join(random.choices(string.ascii_uppercase, k=8))
        numbers = range(1, SAMPLES_PER_MANIFEST + 1)
        self.tube_ids = [f'PW{tube_number:07}{n}' for n in numbers]
        self.specimen_ids = [f'ERGA_PW{collector}_0001_00{n}' for n in numbers]

    def write(self, file_name='erga_manifest.xlsx', **changes):
        # `data_only` reads the values that the fixture's formulas had when it
        # was last saved in Excel. openpyxl can't calculate them itself so,
        # they would otherwise reach COPO as blank cells.
        source = openpyxl.load_workbook(ERGA_MANIFEST, data_only=True)
        rows = source['Metadata Entry'].iter_rows(values_only=True)
        header = [str(name).strip() for name in next(rows)]

        workbook = openpyxl.Workbook()
        sheet = workbook.active
        sheet.title = 'Metadata Entry'
        sheet.append(header)
        for tube_id, specimen_id, values in zip(self.tube_ids, self.specimen_ids, rows):
            row = {
                **dict(zip(header, values)),
                'TUBE_OR_WELL_ID': tube_id,
                'SPECIMEN_ID': specimen_id,
                **changes,
            }
            sheet.append([row[name] for name in header])

        path = os.path.join(self.directory, file_name)
        workbook.save(path)
        return path

    def write_updated(self):
        return self.write(
            'erga_manifest_updated.xlsx', DATE_OF_COLLECTION=datetime(2023, 8, 31)
        )

    def write_with_permits(self):
        return self.write(
            'erga_manifest_with_permits.xlsx',
            SAMPLING_PERMITS_REQUIRED='Y',
            SAMPLING_PERMITS_DEF='TEST',
            SAMPLING_PERMITS_FILENAME=PERMIT_FILE_NAME,
        )


def write_checklist_manifest(path, checklist_id, rows):
    # The reads and barcoding manifests have one sheet, whose name starts with
    # the checklist's ID. `rows` are {column label: value}.
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = checklist_id
    sheet.append(list(rows[0]))
    for row in rows:
        sheet.append(list(row.values()))
    workbook.save(path)
    return path


class ErgaProfile:
    '''An ERGA profile, and the temporary associated types that it belongs to.'''

    def __init__(self, title):
        self.title = title
        suffix = uuid.uuid4().hex[:8].upper()
        # The test user approves samples for the first type. Nobody belongs to
        # the second so, samples that also need its approval stay pending.
        self.approver_type = f'PLAYWRIGHT_APPROVER_{suffix}'
        self.other_type = f'PLAYWRIGHT_OTHER_{suffix}'
        self.id = None
        self.image_names = []

    def create(self, needs_other_approval=False):
        run_django_shell(
            'from django.contrib.auth.models import User\n'
            'from src.apps.copo_core.models import AssociatedProfileType\n'
            f'user = User.objects.get(username={TEST_USER_USERNAME!r})\n'
            f'for name in ({self.approver_type!r}, {self.other_type!r}):\n'
            '    AssociatedProfileType().create_associated_profile_type(\n'
            '        name=name, label=name, is_approval_required=True)\n'
            f'AssociatedProfileType.objects.get(name={self.approver_type!r}).users.add(user)\n'
        )
        types = [self.approver_type]
        if needs_other_approval:
            types.append(self.other_type)
        self.id = insert_profile(
            self.title, DESCRIPTION, 'erga', TEST_USER_USERNAME, types
        )
        return self

    def delete(self):
        delete_profile_by_title(self.title)
        if not self.id:
            return
        delete_data_files(self.id)
        run_django_shell(
            'import shutil\n'
            'from pathlib import Path\n'
            'from django.conf import settings\n'
            'from common.dal.collections import handle_dict\n'
            'from src.apps.copo_core.models import AssociatedProfileType\n'
            f'names = ({self.approver_type!r}, {self.other_type!r})\n'
            'AssociatedProfileType.objects.filter(name__in=names).delete()\n'
            f"handle_dict['validationQueue'].delete_many({{'profile_id': {self.id!r}}})\n"
            f"shutil.rmtree(Path(settings.MEDIA_ROOT) / 'sample_permits' / {self.id!r}, ignore_errors=True)\n"
            # Celery copies the data files of saved records to these folders
            f"shutil.rmtree(Path(settings.MEDIA_ROOT) / 'ena_assembly_files' / {self.id!r}, ignore_errors=True)\n"
            f"shutil.rmtree(Path(settings.LOCAL_UPLOAD_PATH) / {self.id!r}, ignore_errors=True)\n"
            f"handle_dict['datafile'].delete_many({{'name': {{'$in': {self.image_names!r}}}}})\n"
            f'for name in {self.image_names!r}:\n'
            "    (Path(settings.MEDIA_ROOT) / 'sample_images' / name).unlink(missing_ok=True)\n"
        )

    def add_samples(self, manifest_path, status='pending'):
        # Saves a manifest's samples the way DtolSpreadsheet.save_records()
        # does, without its request to Sanger's ToLID service, which registers
        # each specimen there.
        return query_django_shell(
            'import uuid\n'
            'import numpy as np\n'
            'import pandas\n'
            'from django.conf import settings\n'
            'from common.dal.profile_da import Profile\n'
            'from common.dal.sample_da import Sample\n'
            'from common.schema_versions.lookup import dtol_lookups as lookup\n'
            'from common.utils.helpers import get_datetime\n'
            'from src.apps.copo_dtol_upload.utils.dtol_spreadsheet import make_species_list\n'
            f'data = pandas.read_excel({manifest_path!r}, keep_default_na=False, na_values=lookup.NA_VALS)\n'
            "data = data.replace(np.nan, '').astype(str).apply(lambda column: column.str.strip())\n"
            'manifest_id = str(uuid.uuid4())\n'
            'result = []\n'
            "for row in data.to_dict('records'):\n"
            '    row.update(\n'
            "        manifest_version=settings.MANIFEST_VERSION.get('ERGA', '0'),\n"
            "        sample_type='erga', tol_project='ERGA', manifest_id=manifest_id,\n"
            f"        associated_tol_project=' | '.join(Profile().get_record({self.id!r})['associated_type']),\n"
            f"        biosample_accession=[], status={status!r},\n"
            "        rack_tube=row.get('RACK_OR_PLATE_ID', '') + '/' + row['TUBE_OR_WELL_ID'])\n"
            f'    sample = Sample(profile_id={self.id!r}).save_record(auto_fields={{}}, **make_species_list(row))\n'
            "    result.append(str(sample['_id']))\n"
            f"Profile().get_collection_handle().update_one({{'title': {self.title!r}}},\n"
            "    {'$set': {'first_manifest_date_created': get_datetime()}})"
        )

    def get_samples(self):
        return query_django_shell(
            'from common.dal.collections import handle_dict\n'
            "fields = ('SPECIMEN_ID', 'DATE_OF_COLLECTION', 'SAMPLING_PERMITS_FILENAME',\n"
            "          'status', 'error', 'biosampleAccession', 'sraAccession')\n"
            "result = [{**{f: s.get(f, '') for f in fields}, 'approval': sorted(s.get('approval') or {}),\n"
            "           'TAXON_ID': s['species_list'][0]['TAXON_ID'], 'read': s.get('read', [])}\n"
            f"          for s in handle_dict['sample'].find({{'profile_id': {self.id!r}}}).sort('SPECIMEN_ID')]"
        )

    def accept_samples(self):
        # Leave the samples as ENA's acceptance of them does. The accessions
        # are made up so, nothing that uses them can be submitted to ENA.
        number = random.randrange(10**8)
        run_django_shell(
            'from common.dal.collections import handle_dict\n'
            'from common.utils.helpers import get_datetime, get_not_deleted_flag\n'
            'accessions = []\n'
            f"for n, sample in enumerate(handle_dict['sample'].find({{'profile_id': {self.id!r}}}).sort('SPECIMEN_ID')):\n"
            f"    biosample, sra = f'SAMEA9{number:08}{{n}}', f'ERS9{number:08}{{n}}'\n"
            "    handle_dict['sample'].update_one({'_id': sample['_id']}, {'$set': {\n"
            "        'status': 'accepted', 'biosampleAccession': biosample, 'sraAccession': sra}})\n"
            "    accessions.append({'sample_id': str(sample['_id']), 'sample_accession': sra,\n"
            "                       'biosample_accession': biosample})\n"
            "handle_dict['submission'].insert_one({\n"
            f"    'profile_id': {self.id!r}, 'repository': 'ena', 'complete': 'false',\n"
            "    'deleted': get_not_deleted_flag(), 'date_modified': get_datetime(),\n"
            f"    'accessions': {{'project': [{{'accession': 'PRJEB9{number:08}'}}], 'sample': accessions}}}})\n"
        )

    def add_accepted_read(self, specimen_id):
        # Give the sample a read that ENA accepted. Returns its run accession.
        number = random.randrange(10**8)
        run_django_shell(
            'from common.dal.collections import handle_dict\n'
            f"handle_dict['sample'].update_one({{'profile_id': {self.id!r}, 'SPECIMEN_ID': {specimen_id!r}}},\n"
            "    {'$set': {'read': [{'file_id': 'playwright', 'file_name': 'r.fastq.gz', 'status': 'accepted'}]}})\n"
            f"handle_dict['submission'].update_one({{'profile_id': {self.id!r}}}, {{'$set': {{\n"
            f"    'accessions.run': [{{'accession': 'ERR9{number:08}', 'alias': 'a', 'datafiles': ['playwright']}}],\n"
            f"    'accessions.experiment': [{{'accession': 'ERX9{number:08}', 'alias': 'a'}}]}}}})\n"
        )
        return f'ERR9{number:08}'

    def set_submission_in_progress(self, component):
        # COPO saves a record without scheduling its submission while an earlier
        # submission of the same component is being sent. Celery leaves
        # such a submission alone for an hour, so nothing goes to ENA.
        records = {'assembly': 'assemblies', 'seq_annotation': 'seq_annotations'}
        run_django_shell(
            'from common.dal.collections import handle_dict\n'
            'from common.utils.helpers import get_datetime\n'
            f"handle_dict['submission'].update_one({{'profile_id': {self.id!r}}}, {{'$set': {{\n"
            f"    '{component}_status': 'sending', '{records[component]}': ['earlier_record'],\n"
            "    'date_modified': get_datetime()}})\n"
        )

    def upload_data_files(self, files):
        upload_data_files(self.id, files)

    def add_sample_image(self, specimen_id):
        # Saves an image the way DtolSpreadsheet does when images are uploaded
        # with a manifest. Returns its file name.
        file_name = f'{specimen_id}-1.png'
        self.image_names.append(file_name)
        run_django_shell(
            'import base64\n'
            'from pathlib import Path\n'
            'from django.conf import settings\n'
            'from common.dal.collections import handle_dict\n'
            "folder = Path(settings.MEDIA_ROOT) / 'sample_images'\n"
            'folder.mkdir(parents=True, exist_ok=True)\n'
            f'(folder / {file_name!r}).write_bytes(base64.b64decode({IMAGE_BASE64!r}))\n'
            "handle_dict['datafile'].insert_one({\n"
            f"    'name': {file_name!r}, 'profile_id': {self.id!r},\n"
            f"    'file_location': str(Path(settings.MEDIA_URL) / 'sample_images' / {file_name!r})}})\n"
        )
        return file_name

    def get_records(self, component):
        return query_django_shell(
            'from bson import json_util\n'
            'from common.dal.collections import handle_dict\n'
            f"records = list(handle_dict[{component!r}].find({{'profile_id': {self.id!r}}}))\n"
            'result = json.loads(json_util.dumps(records))'
        )
