'''
Note: 
    - ENA Webin data file upload area discards test submissions daily 
      and data files older than 2 months.
    - Read data files are uploaded using FTP or Aspera to the path on ENA, 
      `<submission_id>/reads/`
    - As regards unit and playwright tests, submissions are made with 
      `-test` tag and are uploaded to the path on ENA, 
      `webin-cli-test/<context>/<NAME>/`
'''

import ftplib
import re
import ssl
from datetime import datetime, timezone

from .generic_helper import ENA_UPLOAD_HOST


WEBIN_CLI_TEST_FOLDER = 'webin-cli-test'


class ReusedSessionFTP_TLS(ftplib.FTP_TLS):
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


def connect(login, password, timeout=30):
    # Log into the upload area over TLS with file listings encrypted
    ftp = ReusedSessionFTP_TLS(
        ENA_UPLOAD_HOST, timeout=timeout, context=ssl.create_default_context()
    )
    ftp.login(login, password)
    ftp.prot_p()
    return ftp


def close(ftp):
    try:
        ftp.quit()
    except Exception:
        ftp.close()


def webin_cli_test_upload_folder(context, name):
    # The folder Webin-CLI uploads to for a -test submission with this manifest NAME.'''
    return f'{WEBIN_CLI_TEST_FOLDER}/{context}/{re.sub(r"[^A-Za-z0-9_.-]", "_", name)}'


def list_folder(ftp, path):
    try:
        return [p for p in ftp.nlst(path) if p != path]
    except ftplib.error_perm:
        return []


def _is_file(ftp, path):
    try:
        ftp.size(path)
        return True
    except ftplib.error_perm:
        return False


def newest_modified_time(ftp, path):
    '''When the newest file under path was uploaded (UTC), or None if it has no files.'''
    if _is_file(ftp, path):
        # MDTM answers '213 YYYYMMDDHHMMSS' in UTC
        stamp = ftp.voidcmd(f'MDTM {path}').split()[-1][:14]
        return datetime.strptime(stamp, '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
    times = [newest_modified_time(ftp, p) for p in list_folder(ftp, path)]
    times = [t for t in times if t]
    return max(times) if times else None


def delete_tree(ftp, path):
    # Delete files and folders under a path and return the files deleted
    if _is_file(ftp, path):
        ftp.delete(path)
        return 1
    deleted = sum(delete_tree(ftp, p) for p in list_folder(ftp, path))
    ftp.rmd(path)
    return deleted


def delete_upload_folder(folder, login, password):
    # Delete folders and everything within them.
    ftp = connect(login, password)
    try:
        try:
            deleted = delete_tree(ftp, folder)
        except ftplib.error_perm:
            if not list_folder(ftp, folder):
                return f'Nothing to delete: {folder} is not in the upload area'
            raise
        return f'Deleted {folder} ({deleted} file(s)) from the upload area'
    finally:
        close(ftp)
