from common.repositories.shared.aspera import ASPERA_PATH, run_aspera_command
from common.utils.helpers import get_env

BIOIMAGE_UPLOAD_PASSWORD = get_env("BIOIMAGE_PASSWORD")
BIOIMAGE_SERVER = get_env("BIOIMAGE_SERVER")
BIOIMAGE_UPLOAD_PATH = get_env("BIOIMAGE_PATH")

BIOIMAGE_ASPERA_PORT = 33001
BIOIMAGE_ASPERA_KEY = f'{ASPERA_PATH}/etc/asperaweb_id_dsa.openssh'


def upload_with_aspera(sources, move_after_transfer_to):
    # Upload `sources` (which are files or folders) to the BioImage Archive.
    # Then, move them locally to the `move_after_transfer_to` folder.
    return run_aspera_command(
        sources,
        f'{BIOIMAGE_SERVER}:{BIOIMAGE_UPLOAD_PATH}',
        BIOIMAGE_UPLOAD_PASSWORD,
        port=BIOIMAGE_ASPERA_PORT,
        rate_limit='50M',
        options=[
            '--move-after-transfer',
            move_after_transfer_to,
            '-i',
            BIOIMAGE_ASPERA_KEY,
        ],
        timeout=None,
    )
