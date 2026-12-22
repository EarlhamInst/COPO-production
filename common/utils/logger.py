import os
import re
import traceback
from datetime import datetime, timedelta

from django.conf import settings
from django.core.files.uploadedfile import (
    InMemoryUploadedFile,
    TemporaryUploadedFile,
)
from django.core.files.uploadhandler import FileUploadHandler
from django.utils.html import strip_tags

from common.exceptions import CopoRuntimeError
from common.lookup.copo_enums import Loglvl, Logtype, bcolors


class Logger:

    def __init__(
        self, logfile_path="logs", system_level=Loglvl.INFO, log_type=Logtype.FILE
    ):
        self.level = system_level
        self.log_type = log_type
        self.logfile_path = logfile_path

    # -- Private helpers --

    def _log_to_console(self, msg, lvl=Loglvl.ERROR):
        # log to console in colour
        msg = str(msg)
        if lvl.value == Loglvl.ERROR.value:
            print(str(bcolors.FAIL.value + msg + bcolors.ENDC.value))
            raise CopoRuntimeError(message="Whoops! - Something went wrong.")
        elif lvl.value == Loglvl.WARNING.value:
            print(str(bcolors.WARNING.value + msg + bcolors.ENDC.value))
        elif lvl.value == Loglvl.INFO.value:
            print(str(bcolors.OKGREEN.value + msg + bcolors.ENDC.value))

    def _log_to_file(self, msg, lvl=Loglvl.WARNING):
        msg = str(msg)
        log_dir = os.path.join(settings.BASE_DIR, self.logfile_path)
        os.makedirs(log_dir, exist_ok=True)  # Ensure that 'logs' directory exists

        if settings.DEBUG or lvl != Loglvl.DEBUG:
            with open(
                os.path.join(log_dir, f'{datetime.now().date()}.log'),
                'a+',
                encoding='utf-8',
            ) as file:
                time = datetime.now()
                # time = str(time.hour) + "-" + str(time.minute) + "-" + str(time.second)
                file.write(lvl.name + " - [" + str(time) + "]: " + msg + "\n")

    def _to_plain_text(self, msg):
        # Convert HTML formatting into plain text
        msg = re.sub(r'<br\s*/?>|</li>', '; ', str(msg))
        return strip_tags(msg).strip('; ')

    # --- Logging ---

    def log(self, msg, level=Loglvl.INFO, type=Logtype.FILE):
        return self._log_to_file(msg, level)

    def debug(self, msg):
        return self._log_to_file(msg, Loglvl.DEBUG)

    def exception(self, e):
        self.error(e)
        self.error(traceback.format_exc())

    def error(self, msg):
        return self._log_to_file(msg, Loglvl.ERROR)

    # --- Logging to files ---
    def housekeeping_logfile(self):
        housekeep_timestamp = datetime.timestamp(datetime.now() + timedelta(days=-7))
        with os.scandir(os.path.join(settings.BASE_DIR, self.logfile_path)) as ls:
            for logFile in ls:
                if os.path.getctime(logFile) < housekeep_timestamp:
                    os.remove(logFile)

    # --- Logging submissions ---
    def submission(self, msg, submission_id, level=Loglvl.INFO):
        self._log_to_file(
            f'[Submission: {submission_id}] {self._to_plain_text(msg)}', level
        )


# Shared default instance
logger = Logger()


class LogUploadHandler(FileUploadHandler):
    """
    Upload handler that streams data into a temporary file.
    """

    def new_file(self, *args, **kwargs):
        """
        Create the file object to append to as data is coming in.
        """
        super().new_file(*args, **kwargs)
        self.file = TemporaryUploadedFile(
            self.file_name, self.content_type, 0, self.charset, self.content_type_extra
        )
        logger.info("uploading new file " + self.file_name)

    def receive_data_chunk(self, raw_data, start):
        self.file.write(raw_data)

    def file_complete(self, file_size):
        self.file.seek(0)
        self.file.size = file_size
        logger.info("file uploaded " + self.file_name)
        return self.file


# -- Deprecated: kept for reference, not used --
'''
def get_copo_exception(key):
    messages = json_to_pytype(MESSAGES_LKUPS["exception_messages"])["properties"]
    return messages.get(key, str())
'''
