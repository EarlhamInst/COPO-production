'''Delete what COPO's external tests upload to ENA's Webin upload area.

ENA discards test submissions every day while the test files are deleted 2 
months after they have ben submitted.

ENA Webin-CLI puts submitted test files i.e. submissions made with
with `-test` tag in the directory, webin-cli-test/<context>/<NAME>/, with every 
character of the manifest `NAME` other than a letter, digit, '-', '_' or '.' 
replaced by '_'.
'''

import ftplib
import re
import ssl

import pytest

from common.ena_utils import ena_helper

UPLOAD_HOST = 'webin2.ebi.ac.uk'
TEST_UPLOAD_ROOT = 'webin-cli-test'
# Only folders with this in their name are deleted, so a mistake in a test
# cannot delete anything else in the shared upload area
TEST_FOLDER_MARKER = 'COPO_external_test'


class _ReusedSessionFTP_TLS(ftplib.FTP_TLS):
    '''FTP_TLS whose data connections reuse the control connection's TLS session.

    ENA's server (vsftpd) refuses data connections that do not, with
    "522 SSL connection failed: session reuse required".
    '''

    def ntransfercmd(self, cmd, rest=None):
        conn, size = ftplib.FTP.ntransfercmd(self, cmd, rest)
        if self._prot_p:
            conn = self.context.wrap_socket(
                conn, server_hostname=self.host, session=self.sock.session
            )
        return conn, size


def webin_cli_test_upload_folder(context, name):
    '''The folder Webin-CLI uploads to for a -test submission with this manifest NAME.'''
    return f'{TEST_UPLOAD_ROOT}/{context}/{re.sub(r"[^A-Za-z0-9_.-]", "_", name)}'


def delete_upload_folder(folder, login, password):
    '''Delete folder and the files in it from the Webin upload area.

    Returns a message saying what happened. A folder that is not there, because
    nothing was uploaded, is not an error.
    '''
    if (
        not folder.startswith(f'{TEST_UPLOAD_ROOT}/')
        or TEST_FOLDER_MARKER not in folder
    ):
        raise ValueError(
            f'Refusing to delete {folder}: not a COPO external test folder'
        )

    ftp = _ReusedSessionFTP_TLS(
        UPLOAD_HOST, timeout=30, context=ssl.create_default_context()
    )
    try:
        ftp.login(login, password)
        ftp.prot_p()  # encrypt the file listing too
        try:
            files = ftp.nlst(folder)
        except ftplib.error_perm:  # some servers answer 550 for a missing folder
            files = []
        for path in files:
            ftp.delete(path)
        try:
            ftp.rmd(folder)
        except ftplib.error_perm:
            if not files:  # others list a missing folder as empty
                return f'Nothing to delete: {folder} is not in the upload area'
            raise
        return f'Deleted {folder} ({len(files)} file(s)) from the upload area'
    finally:
        try:
            ftp.quit()
        except Exception:
            ftp.close()


@pytest.fixture
def delete_uploads_afterwards():
    '''Folders added to this list are deleted from the Webin upload area after the test.

    ENA discards test submissions daily, but the uploaded files stay in the upload
    area (shared with production) until ENA clears them after 2 months.
    '''
    folders = []
    yield folders
    for folder in folders:
        try:
            print(
                delete_upload_folder(
                    folder, ena_helper.user_token, ena_helper.pass_word
                )
            )
        except Exception as e:  # clean-up must not hide the test's own result
            print(f'Could not delete {folder} from the upload area: {e}')
