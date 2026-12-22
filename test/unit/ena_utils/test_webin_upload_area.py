'''Unit tests for listing, dating and deleting data files in ENA's Webin upload area,
and for the guard that stops the external tests deleting anything but their folder.

To execute these tests, run: $ pytest test/unit/ena_utils/test_webin_upload_area.py
'''

import ftplib
from datetime import datetime, timezone
from unittest import mock

import pytest

from common.repositories.ena.upload import webin_upload_area
from test.unit.ena_utils import webin_upload_area as test_upload_area

FOLDER = 'webin-cli-test/annotation/COPO_external_test_copo_test_aspera_63fa4e674785'


class FakeUploadArea:
    '''An in-memory stand-in for ENA's FTP server: {file path: upload time} plus folders.'''

    def __init__(self, files, folders=()):
        self.files = dict(files)
        self.folders = set(folders)
        for path in self.files:  # every parent of a file is a folder
            parts = path.split('/')
            self.folders.update('/'.join(parts[:i]) for i in range(1, len(parts)))
        self.quit = mock.Mock()

    def nlst(self, path=''):
        if path in self.files:
            return [path]
        if path and path not in self.folders:
            raise ftplib.error_perm('550 No such file or directory')
        prefix = f'{path}/' if path else ''
        children = {
            prefix + p[len(prefix) :].split('/')[0]
            for p in self.files.keys() | self.folders
            if p.startswith(prefix) and p != path
        }
        return sorted(c if path else c.split('/')[0] for c in children)

    def size(self, path):
        if path not in self.files:
            raise ftplib.error_perm('550 Could not get file size')
        return 1

    def voidcmd(self, command):
        path = command.split(' ', 1)[1]
        return f'213 {self.files[path]:%Y%m%d%H%M%S}'

    def delete(self, path):
        del self.files[path]

    def rmd(self, path):
        if path not in self.folders or self.nlst(path):
            raise ftplib.error_perm('550 Remove directory operation failed')
        self.folders.remove(path)


OLD = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
NEW = datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc)


def test_upload_folder_is_named_like_webin_cli_names_it():
    # A real folder Webin-CLI made for the NAME 'COPO external test_copo_test_aspera_63fa4e674785'
    assert (
        webin_upload_area.webin_cli_test_upload_folder(
            'annotation', 'COPO external test_copo_test_aspera_63fa4e674785'
        )
        == FOLDER
    )


def test_newest_modified_time_looks_through_nested_folders():
    ftp = FakeUploadArea({'sub1/reads/a.fq.gz': OLD, 'sub1/reads/tmp/b.fq.gz': NEW})

    assert webin_upload_area.newest_modified_time(ftp, 'sub1') == NEW
    assert webin_upload_area.newest_modified_time(ftp, 'missing') is None


def test_delete_tree_deletes_nested_files_then_folders():
    ftp = FakeUploadArea(
        {'sub1/reads/a.fq.gz': OLD, 'sub1/reads/tmp/b.fq.gz': OLD, 'sub2/c.fq.gz': OLD}
    )

    assert webin_upload_area.delete_tree(ftp, 'sub1') == 2

    assert list(ftp.files) == ['sub2/c.fq.gz']
    assert not any(f.startswith('sub1') for f in ftp.folders)


@pytest.fixture
def upload_area():
    ftp = FakeUploadArea({f'{FOLDER}/annotation.gff3.gz': OLD})
    with mock.patch.object(webin_upload_area, 'connect', return_value=ftp):
        yield ftp


def test_delete_upload_folder_deletes_it_and_closes_the_connection(upload_area):
    message = webin_upload_area.delete_upload_folder(FOLDER, 'Webin-1', 'secret')

    assert message == f'Deleted {FOLDER} (1 file(s)) from the upload area'
    assert FOLDER not in upload_area.folders
    upload_area.quit.assert_called_once()


def test_a_missing_folder_is_not_an_error(upload_area):
    message = webin_upload_area.delete_upload_folder(
        'webin-cli-test/annotation/COPO_external_test_missing', 'Webin-1', 'secret'
    )

    assert message.startswith('Nothing to delete')
    assert upload_area.files  # nothing else was touched


@pytest.mark.parametrize(
    'folder',
    [
        '6a8716dbbf7291e831d05357',  # a production upload
        'webin-cli-test/genome/Test_assembly',  # a test folder not made by these tests
        'COPO_external_test_x',  # outside webin-cli-test
    ],
)
def test_external_tests_can_only_delete_their_own_folders(folder):
    with mock.patch.object(webin_upload_area, 'connect') as connect:
        with pytest.raises(ValueError, match='Refusing to delete'):
            test_upload_area.delete_upload_folder(folder, 'Webin-1', 'secret')

    connect.assert_not_called()
