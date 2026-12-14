import os
import traceback
from datetime import datetime, timedelta

from django.conf import settings

from common.exceptions import CopoRuntimeError
from common.lookup.copo_enums import Loglvl, Logtype, bcolors


class Logger:

    def __init__(
        self, logfile_path="logs", system_level=Loglvl.INFO, log_type=Logtype.FILE
    ):
        self.level = system_level
        self.log_type = log_type
        self.logfile_path = logfile_path

    def log(self, msg, level=Loglvl.INFO, type=Logtype.FILE):
        return self._log_to_file(msg, level)

    def debug(self, msg):
        return self._log_to_file(msg, Loglvl.DEBUG)

    def exception(self, e):
        self.error(e)
        self.error(traceback.format_exc())

    def error(self, msg):
        return self._log_to_file(msg, Loglvl.ERROR)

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

    def housekeeping_logfile(self):
        housekeep_timestamp = datetime.timestamp(datetime.now() + timedelta(days=-7))
        with os.scandir(os.path.join(settings.BASE_DIR, self.logfile_path)) as ls:
            for logFile in ls:
                if os.path.getctime(logFile) < housekeep_timestamp:
                    os.remove(logFile)

    '''
    def get_copo_exception(key):
        messages = json_to_pytype(MESSAGES_LKUPS["exception_messages"])["properties"]
        return messages.get(key, str())
    '''
