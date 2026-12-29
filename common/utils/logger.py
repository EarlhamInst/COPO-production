import os
import re
import traceback
from datetime import datetime, timedelta

from django.conf import settings
from django.core.files.uploadedfile import InMemoryUploadedFile
from django.utils.html import strip_tags

from common.lookup.copo_enums import Loglvl, Logtype


class Logger:

    def __init__(
        self, logfile_path="logs", system_level=Loglvl.INFO, log_type=Logtype.FILE
    ):
        self.level = system_level
        self.log_type = log_type
        self.logfile_path = logfile_path

    # -- Private helpers --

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
    def housekeep_log_files(self):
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
