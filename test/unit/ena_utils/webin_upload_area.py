'''Delete what the external unit tests upload to ENA's Webin upload area.

ENA discards test submissions daily and test files after 2 months

ENA Webin-CLI puts submitted test files i.e. submissions made with
the `-test` tag in the directory, webin-cli-test/<context>/<NAME>/, with every
character of the manifest `NAME` other than a letter, digit, '-', '_' or '.'
replaced by '_'.

'''

import pytest

from common.repositories.ena import submission
from common.repositories.ena.upload import webin_upload_area

# Only folders with this in their name are deleted
TEST_FOLDER_MARKER = 'COPO_external_test'


def delete_upload_folder(folder, login, password):
    # Delete one of the external tests' folders
    if (
        not folder.startswith(f'{webin_upload_area.WEBIN_CLI_TEST_FOLDER}/')
        or TEST_FOLDER_MARKER not in folder
    ):
        raise ValueError(
            f'Refusing to delete {folder} because it is not a COPO external test folder'
        )
    return webin_upload_area.delete_upload_folder(folder, login, password)


@pytest.fixture
def delete_uploads_afterwards():
    # Folders added to this list are deleted from the Webin
    # upload area after the test.
    folders = []
    yield folders
    for folder in folders:
        try:
            print(
                delete_upload_folder(
                    folder, submission.user_token, submission.pass_word
                )
            )
        except Exception as e:
            print(f'Could not delete {folder} from the upload area: {e}')
