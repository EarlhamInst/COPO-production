'''Unit tests for deleting external tests' uploads from ENA's Webin upload area.

To execute these tests, run: $ pytest test/unit/ena_utils/test_webin_upload_area.py
'''

import ftplib
from unittest import mock

import pytest

from test.unit.ena_utils import webin_upload_area

FOLDER = 'webin-cli-test/annotation/COPO_external_test_copo_test_aspera_63fa4e674785'


def test_upload_folder_is_named_like_webin_cli_names_it():
    # A real folder Webin-CLI made for the NAME 'COPO external test_copo_test_aspera_63fa4e674785'
    assert (
        webin_upload_area.webin_cli_test_upload_folder(
            'annotation', 'COPO external test_copo_test_aspera_63fa4e674785'
        )
        == FOLDER
    )


@pytest.mark.parametrize(
    'folder',
    [
        '6a8716dbbf7291e831d05357',  # a production upload
        'webin-cli-test/genome/Test_assembly',  # a test folder not made by these tests
        'COPO_external_test_x',  # outside webin-cli-test
    ],
)
def test_only_copo_external_test_folders_can_be_deleted(folder):
    with mock.patch.object(webin_upload_area, '_ReusedSessionFTP_TLS') as ftp:
        with pytest.raises(ValueError, match='Refusing to delete'):
            webin_upload_area.delete_upload_folder(folder, 'Webin-1', 'secret')

    ftp.assert_not_called()


@pytest.fixture
def ftp():
    with mock.patch.object(webin_upload_area, '_ReusedSessionFTP_TLS') as ftp_class:
        yield ftp_class.return_value


def test_files_then_folder_are_deleted(ftp):
    ftp.nlst.return_value = [f'{FOLDER}/annotation.gff3.gz']

    message = webin_upload_area.delete_upload_folder(FOLDER, 'Webin-1', 'secret')

    ftp.login.assert_called_once_with('Webin-1', 'secret')
    ftp.prot_p.assert_called_once()
    ftp.delete.assert_called_once_with(f'{FOLDER}/annotation.gff3.gz')
    ftp.rmd.assert_called_once_with(FOLDER)
    assert message.startswith('Deleted')


@pytest.mark.parametrize(
    'listing',
    [
        {'return_value': []},  # the folder is listed as empty
        {'side_effect': ftplib.error_perm('550 No such file')},  # or refused
    ],
)
def test_a_missing_folder_is_not_an_error(ftp, listing):
    ftp.nlst.configure_mock(**listing)
    ftp.rmd.side_effect = ftplib.error_perm('550 Remove directory operation failed')

    message = webin_upload_area.delete_upload_folder(FOLDER, 'Webin-1', 'secret')

    assert message.startswith('Nothing to delete')
    ftp.delete.assert_not_called()


def test_the_connection_is_closed_even_when_deleting_fails(ftp):
    ftp.nlst.return_value = [f'{FOLDER}/annotation.gff3.gz']
    ftp.delete.side_effect = ftplib.error_perm('550 Permission denied')

    with pytest.raises(ftplib.error_perm):
        webin_upload_area.delete_upload_folder(FOLDER, 'Webin-1', 'secret')

    ftp.quit.assert_called_once()
