import json
import re

from bson import ObjectId
from django.core.management import BaseCommand, CommandError

from common.dal.sample_da import Sample
from common.dal.submission_da import Submission
from common.repositories.ena import webin_requests as ena_requests
from common.utils.helpers import get_datetime, get_env

# Records EXPERIMENT/RUN accessions that ENA registered for a read submission but was never
# saved in COPO (e.g. the receipt was lost due to a timeout or worker restart). Without them, resubmitting
# fails with the error from ENA - 'The object being added already exists in the submission account'.
#
# Usage: fill in the constants in this Django command and the `RUNS` nested dictionary below then run,
#   $ python manage.py add_missing_read_run_accessions --dry-run
#   $ python manage.py add_missing_read_run_accessions
#
# Add `--repair` to correct runs that have already been saved on the submission whose data files do not
# match the data file IDs (e.g. saved with file names). Combine with `--dry-run` to preview them.
# e.g. python manage.py add_missing_read_run_accessions --repair

PROFILE_ID = ''
PROJECT_ACCESSION = ''
SUBMISSION_ID = ''

# One entry per experiment/run missing from the submission record:
#   alias:                copo-reads-<submission_id>_reads_<datafile_id>
#   datafiles:            refers to the data file names of the run (both files for paired reads)
#   experiment_accession: optional, ERX... which is looked up by alias if omitted
#   run_accession:        optional, ERR... which is looked up by alias if omitted
#
# Omitted accessions are taken from the submission record (i.e. entries saved earlier) and
# otherwise from the project's runs at ENA, matched on alias
RUNS = [
    {
        'datafiles': ['file_name1.fq.gz', 'file_name2.fq.gz'],
        'alias': 'copo-reads-<submission-id>_reads_<first-file-id-of-the-read>',
        'experiment_accession': 'ERX...',
        #'run_accession': 'ERR...',
    },
]


# The class must be named Command, and subclass BaseCommand
class Command(BaseCommand):
    # Show this when the user types help
    help = 'Save ENA run/experiment accessions missing from the `read` dictionary in the submission record'

    def add_arguments(self, parser):
        parser.add_argument(
            '--dry-run',
            action='store_true',
            help='Show what would be saved without writing to the database',
        )
        parser.add_argument(
            '--repair',
            action='store_true',
            help=(
                'Overwrite the data files of runs already saved on the submission '
                'when they do not match the data file IDs'
            ),
        )

    # ENA report results per request
    PROJECT_RUNS_LIMIT = 10000

    def get_project_runs(self):
        if getattr(self, '_project_runs', None) is not None:
            return self._project_runs

        url = f'{get_env('ENA_ENDPOINT_REPORT')}runs/{PROJECT_ACCESSION}'
        user_token = get_env('WEBIN_USER').split('@')[0]
        pass_word = get_env('WEBIN_USER_PASSWORD')

        try:
            response = ena_requests.get(
                url,
                user_token,
                pass_word,
                headers={'accept': '*/*'},
                params={'format': 'json', 'max-results': self.PROJECT_RUNS_LIMIT},
            )
        except Exception as e:
            raise CommandError(
                f'ENA report call failed for {PROJECT_ACCESSION}: '
                + str(e).replace(pass_word, 'xxxxxx')
            )

        if response.status_code != 200:
            raise CommandError(
                f'ENA report error for {PROJECT_ACCESSION}: '
                f'{response.status_code} {response.text}'
            )

        records = response.json()
        if len(records) >= self.PROJECT_RUNS_LIMIT:
            self.stderr.write(
                f'ENA returned {len(records)} runs for {PROJECT_ACCESSION}, the request '
                'limit but some runs may be missing from the lookup'
            )

        self._project_runs = dict()
        for record in records:
            report = record.get('report', dict())
            if report.get('alias'):
                self._project_runs[report['alias']] = report

        return self._project_runs

    def get_run_accession(self, experiment_accession, alias):
        # Runs have the same alias as their experiments
        url = f'{get_env('ENA_ENDPOINT_REPORT')}runs/{experiment_accession}'
        user_token = get_env('WEBIN_USER').split('@')[0]
        pass_word = get_env('WEBIN_USER_PASSWORD')

        try:
            response = ena_requests.get(
                url,
                user_token,
                pass_word,
                headers={'accept': '*/*'},
                params={'format': 'json'},
            )
        except Exception as e:
            raise CommandError(
                f'ENA report call failed for {experiment_accession}: '
                + str(e).replace(pass_word, 'xxxxxx')
            )

        if response.status_code != 200:
            raise CommandError(
                f'ENA report error for {experiment_accession}: '
                f'{response.status_code} {response.text}'
            )

        for record in response.json():
            report = record.get('report', dict())
            if (
                report.get('id')
                and report.get('experimentId') == experiment_accession
                and report.get('alias') == alias
            ):
                return report['id']

        raise CommandError(
            f'No run with alias {alias} found at ENA for {experiment_accession}; '
            "pass 'run_accession' explicitly"
        )

    def validate_runs(self, runs):
        if not runs:
            raise CommandError(
                "The 'RUNS' nested dictionary at the top of this file is empty"
            )

        for run in runs:
            missing = [key for key in ('alias', 'datafiles') if not run.get(key)]
            if missing:
                raise CommandError(f'{run} is missing {missing}')

            if not isinstance(run['datafiles'], list) or not all(run['datafiles']):
                raise CommandError(
                    f"'datafiles' must be a list of data file names in {run}"
                )

            # Aliases are written as copo-reads-<submission_id>_reads_<datafile_id>
            if not run['alias'].startswith(f'copo-reads-{SUBMISSION_ID}_reads_'):
                raise CommandError(
                    f'alias {run['alias']} does not belong to submission {SUBMISSION_ID}'
                )

        return runs

    def get_read(self, sample_handle, file_names):
        # Reads are stored on the sample in the SampleCollection
        # as read.file_name = 'name1,name2' with the matching read.file_id = 'id1,id2'
        # The submission record (i.e. SubmissionCollection) stores the datafile IDs instead.
        sample = sample_handle.find_one(
            {
                'profile_id': PROFILE_ID,
                'read.file_name': {'$regex': re.escape(file_names[0])},
            },
            {'sraAccession': 1, 'read': 1},
        )
        if not sample:
            return None, None

        for read in sample.get('read', list()):
            names = [x.strip() for x in read.get('file_name', str()).split(',')]
            if set(names) == set(file_names):
                return sample, read

        return sample, None

    def get_datafile_ids(self, read, file_names):
        names = [x.strip() for x in read.get('file_name', str()).split(',')]
        ids = [x.strip() for x in read.get('file_id', str()).split(',')]
        if len(names) != len(ids) or not all(ids):
            return None

        id_by_name = dict(zip(names, ids))
        return [id_by_name[name] for name in file_names]

    # A command must define handle()
    def handle(self, *args, **options):
        if not all([PROFILE_ID, PROJECT_ACCESSION, SUBMISSION_ID]):
            raise CommandError(
                'Set PROFILE_ID, PROJECT_ACCESSION and SUBMISSION_ID at the top of this file'
            )

        runs = self.validate_runs(RUNS)
        dry_run = options['dry_run']
        repair = options['repair']

        submission_handle = Submission().get_collection_handle()
        sample_handle = Sample(profile_id=PROFILE_ID).get_collection_handle()

        submission = submission_handle.find_one(
            {'_id': ObjectId(SUBMISSION_ID), 'profile_id': PROFILE_ID},
            {'accessions': 1},
        )
        if not submission:
            raise CommandError(
                f'Submission {SUBMISSION_ID} not found for profile {PROFILE_ID}'
            )

        accessions = submission.get('accessions', dict())
        # run accession == datafiles saved for it
        saved_runs = {
            x.get('accession'): x.get('datafiles', list())
            for x in accessions.get('run', list())
        }
        # alias == run accession, so runs saved earlier need no ENA lookup
        saved_run_aliases = {
            x.get('alias'): x.get('accession') for x in accessions.get('run', list())
        }
        saved_experiments = {
            x.get('accession') for x in accessions.get('experiment', list())
        }
        # alias == experiment accession, so experiments saved earlier need no ENA lookup
        saved_experiment_aliases = {
            x.get('alias'): x.get('accession')
            for x in accessions.get('experiment', list())
        }

        for run in runs:
            alias = run['alias']
            experiment_accession = run.get('experiment_accession') or alias
            file_names = [str(x).strip() for x in run['datafiles']]

            sample, read = self.get_read(sample_handle, file_names)
            if not sample or not sample.get('sraAccession'):
                self.stderr.write(
                    f'Skipping {experiment_accession}: no sample with an sraAccession '
                    f'found for {file_names}'
                )
                continue

            if not read:
                self.stderr.write(
                    f'Skipping {experiment_accession}: no read on sample {sample['_id']} '
                    f'has exactly the files {file_names}'
                )
                continue

            datafiles = self.get_datafile_ids(read, file_names)
            if not datafiles:
                self.stderr.write(
                    f'Skipping {experiment_accession}: read file_id '
                    f"'{read.get('file_id')}' does not match its file names {file_names}"
                )
                continue

            # Build the `alias` from the first data file ID of the pair of reads
            if alias.rsplit('_reads_', 1)[-1] not in datafiles:
                self.stderr.write(
                    f'Skipping {experiment_accession}: alias {alias} does not match '
                    f'datafile ids {datafiles} of {file_names}'
                )
                continue

            sample_accession = sample['sraAccession']

            experiment_accession = run.get(
                'experiment_accession'
            ) or saved_experiment_aliases.get(alias)
            run_accession = run.get('run_accession') or saved_run_aliases.get(alias)

            if not experiment_accession or not run_accession:
                ena_run = self.get_project_runs().get(alias, dict())
                ena_experiment = ena_run.get('experimentId')

                if (
                    experiment_accession
                    and ena_experiment
                    and ena_experiment != experiment_accession
                ):
                    self.stderr.write(
                        f'Skipping {alias}: ENA has its run under {ena_experiment}, '
                        f'not {experiment_accession}'
                    )
                    continue

                experiment_accession = experiment_accession or ena_experiment
                run_accession = run_accession or ena_run.get('id')

            if not experiment_accession:
                self.stderr.write(
                    f'Skipping {alias}: no experiment with this alias on the submission '
                    f'or in {PROJECT_ACCESSION} at ENA; it may not be registered yet'
                )
                continue

            if not run_accession:
                run_accession = self.get_run_accession(experiment_accession, alias)

            run_dict = dict(
                accession=run_accession,
                alias=alias,
                datafiles=datafiles,
                project_accession=PROJECT_ACCESSION,
                sample_accession=sample_accession,
            )
            experiment_dict = dict(
                accession=experiment_accession,
                alias=alias,
                project_accession=PROJECT_ACCESSION,
                sample_accession=sample_accession,
            )

            push = dict()
            if run_accession not in saved_runs:
                push['accessions.run'] = run_dict
            if experiment_accession not in saved_experiments:
                push['accessions.experiment'] = experiment_dict

            # A run that is already saved with other data files
            # (e.g. file names instead of ids)
            saved_datafiles = saved_runs.get(run_accession)
            needs_repair = saved_datafiles is not None and set(saved_datafiles) != set(
                datafiles
            )

            self.stdout.write(
                json.dumps(
                    dict(
                        run=run_dict,
                        experiment=experiment_dict,
                        to_add=list(push),
                        to_repair=(
                            dict(saved=saved_datafiles, corrected=datafiles)
                            if needs_repair
                            else None
                        ),
                    ),
                    indent=2,
                )
            )

            if needs_repair and not repair:
                self.stderr.write(
                    f'{run_accession} is saved with datafiles {saved_datafiles}, '
                    f'not {datafiles}; rerun with --repair to correct it'
                )

            if dry_run:
                continue

            # Update SubmissionCollection
            if push:
                submission_handle.update_one(
                    {'_id': ObjectId(SUBMISSION_ID)}, {'$push': push}
                )
                saved_runs[run_accession] = datafiles
                saved_experiments.add(experiment_accession)

            if needs_repair and repair:
                submission_handle.update_one(
                    {'_id': ObjectId(SUBMISSION_ID)},
                    {'$set': {'accessions.run.$[run].datafiles': datafiles}},
                    array_filters=[{'run.accession': run_accession}],
                )
                saved_runs[run_accession] = datafiles
                self.stdout.write(f'{run_accession} datafiles repaired')

            if not push and not needs_repair:
                self.stdout.write(f'{run_accession} already saved on the submission')

            # Update SampleCollection: Mark the read as `accepted`
            sample_handle.update_one(
                {
                    '_id': sample['_id'],
                    'read': {
                        '$elemMatch': {
                            'file_id': read['file_id'],
                            'status': {'$ne': 'accepted'},
                        }
                    },
                },
                {
                    '$set': {
                        'read.$.status': 'accepted',
                        'date_modified': get_datetime(),
                    }
                },
            )

        self.stdout.write('dry run: nothing written' if dry_run else 'done')
