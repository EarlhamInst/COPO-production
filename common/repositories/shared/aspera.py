import os
import shlex
import subprocess

from common.lookup.copo_enums import Loglvl, Logtype
from common.utils.helpers import get_env
from common.utils.logger import logger

ASPERA_PATH = get_env("ASPERA_PATH")  # "/root/.aspera/cli"
ASCP_DEFAULT_PORT = 33001


def run_aspera_command(
    sources,
    destination,
    password,
    port=ASCP_DEFAULT_PORT,
    rate_limit='300M',
    options=(),
    timeout=None,
):
    '''Use `ascp` to upload sources (i.e. files or folders) to a
    destination which is 'user@host:path'

    The password is passed via the environment variable
    `ASPERA_SCP_PASS` and not on the command line to prevent it
    from showing in the logs or in the process list.
    '''

    cmd = [
        f'{ASPERA_PATH}/bin/ascp',
        '-P',
        str(port),
        '-l',
        rate_limit,
        '-L-',  # Displays ascp's error log
        *options,
        '-d',
        *sources,
        destination,
    ]
    env = dict(os.environ)
    if password:
        env['ASPERA_SCP_PASS'] = password
    logger.log(shlex.join(cmd), level=Loglvl.DEBUG, type=Logtype.FILE)

    try:
        output = subprocess.check_output(
            cmd, env=env, stderr=subprocess.STDOUT, timeout=timeout
        )
        return 0, output.decode(errors='replace')
    except subprocess.CalledProcessError as e:
        return e.returncode, (e.output or b'').decode(errors='replace')
    except subprocess.TimeoutExpired:
        return -1, f'`ascp` timed out after {timeout} seconds'
    except OSError as e:
        return -1, f'`ascp` could not be run: {e}'
