'''Unit tests for saving data files that have been uploaded under Biodata profiles
to their respective upload folder that is based on the component.

Locally, data files that have been uploaded under profiles should be saved
to the path `local_uploads/<profile_id>/<upload_folder>/<file name>`
where `upload_folder` is configured on the component in
`setup_profile_types` Django command.

The `move_biodata_profile_uploads` Django command moves data files that
were already saved to the path, `local_uploads/<profile_id>/<file name>`,
to the updated path based on the `upload_folder`field name.

MongoDB is mocked and moving files on disk uses a temporary directory.

To execute these tests, run: $ pytest test/unit/schema_submission/test_biodata_upload_folders.py
'''

from unittest import mock

import pytest
from django.test import override_settings

from src.apps.copo_core.management.commands import (
    move_biodata_profile_uploads as command,
)
from src.apps.copo_core.management.commands.move_biodata_profile_uploads import (
    MOVE,
    SKIP,
    plan_moves,
)
from src.apps.copo_schema_submission.utils import upload_paths

ROOT = '/copo/local_uploads'
PROFILE = 'p1'
UPLOAD_FOLDERS = {
    'COPO_READ': 'read',
    'COPO_SINGLE_CELL': 'singlecell',
    'COPO_IMAGE_REMBI': 'images',
}
SCHEMA_BY_STUDY = {
    (PROFILE, 'reads_study'): 'COPO_READ',
    (PROFILE, 'image_study'): 'COPO_IMAGE_REMBI',
    (PROFILE, 'edp_study'): 'EI_EDP',
}


def datafile(file_location, study_id='reads_study', _id='d1'):
    return {
        '_id': _id,
        'profile_id': PROFILE,
        'study_id': study_id,
        'file_location': file_location,
    }


def plan(*datafiles):
    return plan_moves(list(datafiles), SCHEMA_BY_STUDY, UPLOAD_FOLDERS, ROOT)


# Upload path for new uploads


@override_settings(LOCAL_UPLOAD_PATH=ROOT)
def test_new_uploads_go_to_the_component_folder():
    assert (
        upload_paths.get_local_upload_path(PROFILE, 'read', 'a.fq.gz')
        == f'{ROOT}/{PROFILE}/read/a.fq.gz'
    )


def test_schema_without_an_upload_folder_is_an_error():
    with mock.patch.object(
        upload_paths, 'get_upload_folders', return_value=UPLOAD_FOLDERS
    ):
        assert upload_paths.get_upload_folder('COPO_READ') == 'read'
        with pytest.raises(upload_paths.UploadFolderNotSetError):
            upload_paths.get_upload_folder('EI_EDP')


# Which files are moved


@pytest.mark.parametrize(
    'study_id, folder', [('reads_study', 'read'), ('image_study', 'images')]
)
def test_file_under_the_profile_folder_moves_to_its_component_folder(study_id, folder):
    [p] = plan(datafile(f'{ROOT}/{PROFILE}/a.fq.gz', study_id))

    assert p['action'] == MOVE
    assert p['new'] == f'{ROOT}/{PROFILE}/{folder}/a.fq.gz'


def test_file_already_in_its_folder_is_left_out():
    assert plan(datafile(f'{ROOT}/{PROFILE}/read/a.fq.gz')) == []


def test_non_biodata_file_is_left_out():
    # e.g. Tree of Life reads, which have no single-cell study
    assert plan(datafile(f'{ROOT}/{PROFILE}/read/a.fq.gz', study_id='')) == []


def test_schema_without_an_upload_folder_is_skipped():
    [p] = plan(datafile(f'{ROOT}/{PROFILE}/a.txt', 'edp_study'))

    assert p['action'] == SKIP
    assert "no upload folder is set for schema 'EI_EDP'" in p['reason']


def test_file_somewhere_unexpected_is_skipped():
    [p] = plan(datafile(f'/copo/media/uploads/{PROFILE}/a.png', 'image_study'))

    assert p['action'] == SKIP
    assert 'not directly under' in p['reason']


def test_new_path_already_used_by_another_record_is_skipped():
    # e.g. re-uploaded after the code change but before this command was run
    old = datafile(f'{ROOT}/{PROFILE}/a.fq.gz', _id='d1')
    new = datafile(f'{ROOT}/{PROFILE}/read/a.fq.gz', _id='d2')

    [p] = plan(old, new)

    assert p['action'] == SKIP
    assert 'already uses the new path' in p['reason']


# Moving a file


@pytest.fixture
def collections():
    datafiles, transfers = mock.MagicMock(), mock.MagicMock()
    with mock.patch.object(command, 'DataFile') as DataFile, mock.patch.object(
        command, 'EnaFileTransfer'
    ) as EnaFileTransfer:
        DataFile.return_value.get_collection_handle.return_value = datafiles
        EnaFileTransfer.return_value.get_collection_handle.return_value = transfers
        yield datafiles, transfers


def move_plan(tmp_path):
    old = tmp_path / PROFILE / 'a.fq.gz'
    new = tmp_path / PROFILE / 'read' / 'a.fq.gz'
    return {
        'action': MOVE,
        'datafile': {'_id': 'd1'},
        'old': str(old),
        'new': str(new),
        'reason': '',
    }


def test_move_updates_disk_datafile_and_transfer_record(tmp_path, collections):
    datafiles, transfers = collections
    p = move_plan(tmp_path)
    (tmp_path / PROFILE).mkdir()
    (tmp_path / PROFILE / 'a.fq.gz').write_bytes(b'reads')

    command.Command()._move(p)

    assert (tmp_path / PROFILE / 'read' / 'a.fq.gz').read_bytes() == b'reads'
    assert not (tmp_path / PROFILE / 'a.fq.gz').exists()
    datafiles.update_one.assert_called_once_with(
        {'_id': 'd1'}, {'$set': {'file_location': p['new']}}
    )
    transfers.update_many.assert_called_once_with(
        {'local_path': p['old']}, {'$set': {'local_path': p['new']}}
    )


def test_file_deleted_by_housekeeping_still_has_its_records_updated(
    tmp_path, collections
):
    datafiles, transfers = collections

    command.Command()._move(move_plan(tmp_path))

    datafiles.update_one.assert_called_once()
    transfers.update_many.assert_called_once()


def test_failed_record_update_puts_everything_back(tmp_path, collections):
    datafiles, transfers = collections
    transfers.update_many.side_effect = RuntimeError('mongo down')
    p = move_plan(tmp_path)
    (tmp_path / PROFILE).mkdir()
    (tmp_path / PROFILE / 'a.fq.gz').write_bytes(b'reads')

    with pytest.raises(RuntimeError):
        command.Command()._move(p)

    assert (tmp_path / PROFILE / 'a.fq.gz').read_bytes() == b'reads'
    assert datafiles.update_one.call_args_list[-1] == mock.call(
        {'_id': 'd1'}, {'$set': {'file_location': p['old']}}
    )


def test_files_being_transferred_are_skipped(tmp_path, collections):
    _, transfers = collections
    downloading, transferring = move_plan(tmp_path), move_plan(tmp_path)
    transferring['old'] = str(tmp_path / PROFILE / 'b.fq.gz')
    (tmp_path / PROFILE).mkdir()
    (tmp_path / PROFILE / 'a.fq.gz.tmp').write_bytes(b'partial')
    transfers.find.return_value = [{'local_path': transferring['old']}]

    command.Command()._skip_files_being_transferred([downloading, transferring])

    assert downloading['action'] == transferring['action'] == SKIP
