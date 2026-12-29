from enum import Enum


class Loglvl(Enum):
    INFO = 1
    WARNING = 2
    ERROR = 3
    DEBUG = 4


class Logtype(Enum):
    CONSOLE = 1
    FILE = 2
