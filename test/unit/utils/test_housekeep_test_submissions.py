'''Unit tests for deleting test submissions made by local, demo and dev instances of COPO.

To execute these tests, run: $ pytest test/unit/utils/test_housekeep_test_submissions.py
'''

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

import pytest
from django.test import override_settings

from common.utils import housekeep_test_submissions as housekeeping
from src.apps.copo_core import custom_context_template
from test.unit.ena_utils.test_webin_upload_area import FakeUploadArea

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(hours=24)
OLD = NOW - timedelta(hours=30)
RECENT = NOW - timedelta(hours=2)

OWN_SUB = '6b0990beffbf6ab39805ca8a'  # A submission in this instance's database
OWN_RECENT_SUB = '6b09856effbf6ab39805ca86'  # This instance's, uploaded recently
OTHER_SUB = (
    '6a8716dbbf7291e831d05357'  # Another COPO instance like the production instance
)


def env(**values):
    return mock.patch.object(housekeeping, 'get_env', side_effect=values.get)


# -- Only on test instances --


@override_settings(IS_TEST_ENVIRONMENT=False)
def test_nothing_is_deleted_on_production():
    with mock.patch.dict(housekeeping.REPOSITORY_CLEAN_UPS, clear=True) as clean_ups:
        clean_ups['ena'] = ena = mock.Mock()
        assert housekeeping.housekeep_test_submissions(NOW) == {}

    ena.assert_not_called()


@override_settings(
    IS_TEST_ENVIRONMENT=True,
    REPOSITORY_UPLOAD_RETENTION_HOURS=24,
    RECORD_RETENTION_DAYS=30,
    REPOSITORY_LABELS={'ena': 'ENA', 'zenodo': 'Zenodo', 'other': 'Other'},
)
def test_every_repository_is_cleaned_even_if_one_fails():
    ena = mock.Mock(side_effect=ConnectionError('FTP is down'))
    zenodo = mock.Mock(return_value={'deleted': [1]})
    with mock.patch.dict(
        housekeeping.REPOSITORY_CLEAN_UPS, {'ena': ena, 'zenodo': zenodo}, clear=True
    ), mock.patch.object(housekeeping, 'logger'), mock.patch.object(
        housekeeping, 'delete_copo_test_records', return_value={'total': 0}
    ) as delete_copo_test_records, mock.patch.object(
        housekeeping, '_expiring_submission_ids', return_value={OWN_SUB}
    ) as expiring, mock.patch.object(
        housekeeping, 'delete_test_status_messages', return_value={'deleted': 2}
    ) as delete_test_status_messages:
        results = housekeeping.housekeep_test_submissions(NOW)

    record_cutoff = NOW - timedelta(days=30)
    expiring.assert_called_once_with(record_cutoff)
    delete_copo_test_records.assert_called_once_with(record_cutoff)
    delete_test_status_messages.assert_called_once_with(record_cutoff)
    assert results['status_messages'] == {'deleted': 2}
    # Uploads use their shorter retention
    ena.assert_called_once_with(CUTOFF, {OWN_SUB})
    zenodo.assert_called_once_with(CUTOFF, {OWN_SUB})
    assert results['ena'] == {'error': 'FTP is down'}
    assert results['zenodo'] == {'deleted': [1]}
    assert 'other' not in results  # a repository with no clean-up is skipped
    assert results['copo'] == {'total': 0}


@pytest.mark.parametrize('hours', [None, 0, -5])
def test_records_are_kept_if_retention_is_never_or_below_one_day(hours):
    ena = mock.Mock(return_value={})
    with override_settings(
        IS_TEST_ENVIRONMENT=True,
        REPOSITORY_UPLOAD_RETENTION_HOURS=24,
        RECORD_RETENTION_DAYS=hours,
        REPOSITORY_LABELS={'ena': 'ENA'},
    ), mock.patch.dict(
        housekeeping.REPOSITORY_CLEAN_UPS, {'ena': ena}, clear=True
    ), mock.patch.object(
        housekeeping, 'logger'
    ), mock.patch.object(
        housekeeping, 'delete_copo_test_records'
    ) as delete_copo_test_records, mock.patch.object(
        housekeeping, '_expiring_submission_ids'
    ) as expiring, mock.patch.object(
        housekeeping, 'delete_test_status_messages'
    ) as delete_test_status_messages:
        results = housekeeping.housekeep_test_submissions(NOW)

    delete_copo_test_records.assert_not_called()
    delete_test_status_messages.assert_not_called()
    expiring.assert_not_called()
    ena.assert_called_once_with(CUTOFF, set())  # Uploads are deleted
    assert 'skipped' in results['copo']


# -- ENA --


@pytest.fixture
def upload_area():
    ftp = FakeUploadArea(
        {
            'webin-cli-test/annotation/COPO_old/annotation.gff3.gz': OLD,
            'webin-cli-test/annotation/COPO_recent/annotation.gff3.gz': RECENT,
            'webin-cli-test/genome/Test_assembly/assembly.fasta.gz': OLD,
            f'{OWN_SUB}/reads/r1.fastq.gz': OLD,
            f'{OWN_RECENT_SUB}/reads/r1.fastq.gz': RECENT,
            f'{OTHER_SUB}/reads/r1.fastq.gz': OLD,
            'test4.txt': OLD,
        }
    )
    with mock.patch.object(
        housekeeping.webin_upload_area, 'connect', return_value=ftp
    ), mock.patch.object(
        housekeeping,
        '_own_submission_ids',
        side_effect=lambda names: {OWN_SUB, OWN_RECENT_SUB} & set(names),
    ), env(
        ENA_SERVICE='https://wwwdev.ebi.ac.uk/ena/submit/drop-box/submit/'
    ):
        yield ftp


def test_old_test_uploads_and_own_read_uploads_are_deleted(upload_area):
    result = housekeeping.delete_ena_test_uploads(CUTOFF)

    assert result['deleted'] == [
        'webin-cli-test/annotation/COPO_old',
        'webin-cli-test/genome/Test_assembly',
        OWN_SUB,
    ]
    assert result['files'] == 3
    assert result['kept'] == ['webin-cli-test/annotation/COPO_recent', OWN_RECENT_SUB]
    upload_area.quit.assert_called_once()


def test_other_instances_uploads_and_other_files_are_never_touched(upload_area):
    housekeeping.delete_ena_test_uploads(CUTOFF)

    assert set(upload_area.files) == {
        'webin-cli-test/annotation/COPO_recent/annotation.gff3.gz',
        f'{OWN_RECENT_SUB}/reads/r1.fastq.gz',
        f'{OTHER_SUB}/reads/r1.fastq.gz',
        'test4.txt',
    }
    # The context folders stay for Webin-CLI's next test submission
    assert {'webin-cli-test/annotation', 'webin-cli-test/genome'} <= upload_area.folders


def test_recent_uploads_of_submissions_being_deleted_are_deleted(upload_area):
    result = housekeeping.delete_ena_test_uploads(CUTOFF, {OWN_RECENT_SUB})

    assert OWN_RECENT_SUB in result['deleted']
    assert result['kept'] == ['webin-cli-test/annotation/COPO_recent']


def test_ena_uploads_are_not_touched_unless_ena_service_is_the_test_service():
    with env(
        ENA_SERVICE='https://www.ebi.ac.uk/ena/submit/drop-box/submit/'
    ), mock.patch.object(housekeeping.webin_upload_area, 'connect') as connect:
        result = housekeeping.delete_ena_test_uploads(CUTOFF)

    assert 'skipped' in result
    connect.assert_not_called()


# -- Zenodo --


def deposition(_id, created, state='unsubmitted', submitted=False):
    return {
        'id': _id,
        'created': created.isoformat(),
        'state': state,
        'submitted': submitted,
    }


@pytest.fixture
def zenodo():
    pages = [
        [deposition(1, OLD), deposition(2, RECENT)],
        [deposition(3, OLD, 'done', True), deposition(4, OLD)],
        [deposition(5, OLD)],  # another COPO instance's draft
        [],
    ]
    with env(ZENODOURL='https://sandbox.zenodo.org/api'), mock.patch(
        'common.repositories.zenodo.client.ZenodoClient'
    ) as client_class, mock.patch.object(
        housekeeping,
        '_own_zenodo_deposition_ids',
        return_value={'1': 'sub1', '2': 'sub2', '3': 'sub3', '4': 'sub4'},
    ):
        client = client_class.return_value
        client.do_get.side_effect = pages
        yield client


def test_old_zenodo_sandbox_drafts_are_deleted(zenodo):
    result = housekeeping.delete_zenodo_test_drafts(CUTOFF)

    assert result == {'deleted': [1, 4], 'kept': [2], 'published_left': 1}
    zenodo.do_delete.assert_has_calls(
        [mock.call('/deposit/depositions/1'), mock.call('/deposit/depositions/4')]
    )


def test_recent_drafts_of_submissions_being_deleted_are_deleted(zenodo):
    result = housekeeping.delete_zenodo_test_drafts(CUTOFF, {'sub2'})

    assert result['deleted'] == [1, 2, 4]
    assert result['kept'] == []


def test_other_instances_zenodo_drafts_are_never_deleted(zenodo):
    housekeeping.delete_zenodo_test_drafts(CUTOFF)

    assert mock.call('/deposit/depositions/5') not in zenodo.do_delete.call_args_list


def test_own_zenodo_deposition_ids_are_read_from_submissions():
    submissions = [
        {
            '_id': 'sub1',
            'accessions': {'study': [{'study_id': 'S1', 'deposition_id': 648937}]},
        },
        {'_id': 'sub2', 'accessions': {'study': [{'study_id': 'S2'}]}},
        {'_id': 'sub3'},
    ]
    with mock.patch('common.dal.submission_da.Submission') as submission:
        submission.return_value.get_collection_handle.return_value.find.return_value = (
            submissions
        )
        assert housekeeping._own_zenodo_deposition_ids() == {'648937': 'sub1'}


def test_all_zenodo_pages_are_read_before_anything_is_deleted(zenodo):
    calls = []
    zenodo.do_get.side_effect = lambda *a, **k: (
        calls.append('get'),
        [[deposition(1, OLD)], []][calls.count('get') - 1],
    )[1]
    zenodo.do_delete.side_effect = lambda *a: calls.append('delete')

    housekeeping.delete_zenodo_test_drafts(CUTOFF)

    assert calls == ['get', 'get', 'delete']


def test_zenodo_is_not_touched_unless_it_is_the_sandbox():
    with env(ZENODOURL='https://zenodo.org/api'), mock.patch(
        'common.repositories.zenodo.client.ZenodoClient'
    ) as client_class:
        result = housekeeping.delete_zenodo_test_drafts(CUTOFF)

    assert 'skipped' in result
    client_class.assert_not_called()


# -- Reminder banner --


@pytest.fixture
def no_admin_banner():
    with mock.patch.multiple(
        custom_context_template,
        Banner=mock.DEFAULT,
        Component=mock.DEFAULT,
        ProfileType=mock.DEFAULT,
        TitleButton=mock.DEFAULT,
        RecordActionButton=mock.DEFAULT,
    ) as models:
        models['Banner'].objects.filter.return_value = []
        yield models


@pytest.mark.parametrize(
    'days, duration', [(1, '1 day'), (7, '7 days'), (30, '30 days')]
)
def test_test_instances_remind_users_that_submissions_are_deleted(
    no_admin_banner, days, duration
):
    with override_settings(IS_TEST_ENVIRONMENT=True, RECORD_RETENTION_DAYS=days):
        banner = custom_context_template.copo_context(mock.Mock())['banner']

    assert (
        banner.header
        == f'This is a COPO test instance: submissions are deleted after {duration}'
    )
    assert banner.dismissible
    assert len(banner.header) <= 78  # Banner.header's maximum length
    assert 'ENA' in banner.body
    assert 'Zenodo' in banner.body
    assert f'Test submissions are deleted after {duration} and' in banner.body


@override_settings(
    IS_TEST_ENVIRONMENT=True,
    RECORD_RETENTION_DAYS=None,
    REPOSITORY_UPLOAD_RETENTION_HOURS=24,
)
def test_banner_when_records_are_kept(no_admin_banner):
    banner = custom_context_template.copo_context(mock.Mock())['banner']

    assert (
        banner.header
        == 'This is a COPO test instance: submissions go to test services only'
    )
    assert len(banner.header) <= 78
    assert 'Data files uploaded to them are deleted after 1 day.' in banner.body


@override_settings(IS_TEST_ENVIRONMENT=True)
def test_an_admin_banner_is_shown_instead(no_admin_banner):
    admin_banner = mock.Mock(header='Maintenance tonight')
    no_admin_banner['Banner'].objects.filter.return_value = [admin_banner]

    assert custom_context_template.copo_context(mock.Mock())['banner'] is admin_banner


@override_settings(IS_TEST_ENVIRONMENT=False)
def test_production_shows_no_reminder(no_admin_banner):
    assert custom_context_template.copo_context(mock.Mock())['banner'] is None


# -- COPO records --


class FakeCollection:
    def __init__(self, records):
        self.records = records

    def _matches(self, record, query):
        for field, condition in query.items():
            value = record.get(field)
            if '$lt' in condition and not (
                value is not None and value < condition['$lt']
            ):
                return False
            if '$exists' in condition and (field in record) != condition['$exists']:
                return False
            if '$nin' in condition and value in condition['$nin']:
                return False
        return True

    def find(self, query, projection=None):
        return [r for r in self.records if self._matches(r, query)]

    def delete_many(self, query):
        before = len(self.records)
        self.records = [r for r in self.records if not self._matches(r, query)]
        return mock.Mock(deleted_count=before - len(self.records))


def test_copo_records_older_than_cutoff_are_deleted():
    collections = {
        'Profiles': FakeCollection(
            [
                {'_id': 'old', 'date_created': OLD},
                {'_id': 'new', 'date_created': RECENT},
            ]
        ),
        'SampleCollection': FakeCollection(
            [{'time_created': OLD}, {'time_created': RECENT}, {'name': 'no date'}]
        ),
        'DataFileCollection': FakeCollection(
            [{'profile_id': 'old'}, {'profile_id': 'new'}, {'date_created': OLD}]
        ),
    }
    configured = [
        ('Profiles', 'date_created'),
        ('SampleCollection', 'time_created'),
        ('DataFileCollection', 'date_created', 'profile_id'),
    ]
    with mock.patch.object(
        housekeeping, 'TEST_ENVIRONMENT_CLEANUP_COLLECTIONS', configured
    ), mock.patch.object(housekeeping, 'get_collection_ref', collections.get):
        result = housekeeping.delete_copo_test_records(CUTOFF)

    assert result == {
        'deleted': {'Profiles': 1, 'SampleCollection': 1, 'DataFileCollection': 2},
        'total': 4,
    }
    assert collections['SampleCollection'].records == [
        {'time_created': RECENT},
        {'name': 'no date'},
    ]
    assert collections['DataFileCollection'].records == [{'profile_id': 'new'}]


def test_submissions_are_only_expiring_if_their_records_are_deleted():
    with mock.patch.object(
        housekeeping,
        'TEST_ENVIRONMENT_CLEANUP_COLLECTIONS',
        [('Profiles', 'date_created')],
    ), mock.patch('common.dal.submission_da.Submission') as submission:
        assert housekeeping._expiring_submission_ids(CUTOFF) == set()
    submission.assert_not_called()


def test_local_copies_are_deleted_with_their_transfer_records(tmp_path):
    profile_folder = tmp_path / 'local_uploads' / 'profile1'
    profile_folder.mkdir(parents=True)
    old_file, recent_file = (
        profile_folder / 'old.fastq.gz',
        profile_folder / 'new.fastq.gz',
    )
    outside_file = tmp_path / 'outside.fastq.gz'
    for f in (old_file, recent_file, outside_file):
        f.write_text('reads')

    transfers = FakeCollection(
        [
            {'created': OLD, 'local_path': str(old_file)},
            {'created': OLD, 'local_path': str(outside_file)},
            {'created': OLD, 'local_path': str(profile_folder / 'missing.fastq.gz')},
            {'created': RECENT, 'local_path': str(recent_file)},
        ]
    )
    with mock.patch.object(
        housekeeping,
        'TEST_ENVIRONMENT_CLEANUP_COLLECTIONS',
        [('EnaFileTransferCollection', 'created')],
    ), mock.patch.object(
        housekeeping, 'get_collection_ref', {'EnaFileTransferCollection': transfers}.get
    ), override_settings(
        LOCAL_UPLOAD_PATH=str(tmp_path / 'local_uploads')
    ):
        result = housekeeping.delete_copo_test_records(CUTOFF)

    assert result['total'] == 3
    assert not old_file.exists()
    assert recent_file.exists()
    assert outside_file.exists()  # outside LOCAL_UPLOAD_PATH: never deleted


# -- Data file transfer milestones --
# They are stored in PostgreSQL so, they are deleted separately


@pytest.fixture
def status_messages():
    # `old | orphaned` is the queryset of the milestones that are deleted
    with mock.patch('src.apps.copo_core.models.StatusMessage') as model:
        old, with_profile = mock.MagicMock(), mock.MagicMock()
        model.objects.filter.side_effect = lambda **query: (
            old if 'created__lt' in query else with_profile
        )
        deleted = old.__or__.return_value
        deleted.delete.return_value = (3, {'copo_core.StatusMessage': 3})
        yield SimpleNamespace(
            model=model, old=old, with_profile=with_profile, deleted=deleted
        )


def test_old_milestones_and_those_of_deleted_profiles_are_deleted(status_messages):
    profiles = FakeCollection([{'_id': 'kept1'}, {'_id': 'kept2'}])

    with mock.patch.object(
        housekeeping, 'get_collection_ref', {'Profiles': profiles}.get
    ):
        result = housekeeping.delete_test_status_messages(CUTOFF)

    assert result == {'deleted': 3}
    assert status_messages.model.objects.filter.call_args_list == [
        mock.call(created__lt=CUTOFF),
        mock.call(profile_id__isnull=False),
    ]
    # Milestones of profiles that no longer exist
    status_messages.with_profile.exclude.assert_called_once_with(
        profile_id__in=['kept1', 'kept2']
    )
    status_messages.old.__or__.assert_called_once_with(
        status_messages.with_profile.exclude.return_value
    )
    status_messages.deleted.delete.assert_called_once_with()


# -- Banner template --


def render_banner(banner):
    from django.template.loader import render_to_string

    return render_to_string('global_banner.html', {'banner': banner})


def test_the_test_instance_reminder_can_be_hidden():
    with override_settings(IS_TEST_INSTANCE=True, RECORD_RETENTION_DAYS=1):
        html = render_banner(custom_context_template.show_test_environment_banner())

    assert 'submissions are deleted after 1 day' in html
    assert 'global-warning-banner-dismiss' in html
    assert 'sessionStorage' in html


def test_banners_from_the_banner_model_cannot_be_hidden():
    # A Banner model instance has no `dismissible` field
    admin_banner = SimpleNamespace(header='Maintenance', body='')

    html = render_banner(admin_banner)

    assert 'Maintenance' in html
    assert 'global-warning-banner-dismiss' not in html
    assert 'sessionStorage' not in html
    # Still keeps the sidebar below a navbar that grows for the banner
    assert '--navbar-height' in html


def test_no_banner_renders_nothing():
    assert render_banner(None).strip() == ''
