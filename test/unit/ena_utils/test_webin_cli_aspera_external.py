'''External test: Webin-CLI uploads files to ENA with Aspera (-submit -ascp)

Submits a small GFF3 annotation to ENA's dev server with `-submit -ascp`, and
checks that Webin-CLI uploaded the file with Aspera. COPO's usual
run_webin_cli retries with FTP when Aspera fails, which would hide an Aspera
failure, so this test runs the Aspera attempt on its own.

Webin-CLI runs the `ascp` it finds on PATH (/root/.aspera/cli/bin in COPO's
image), so this tests the Aspera version in the image: rebuild the image after
changing shared_tools/reposit/.aspera.

Webin-CLI runs with -test because ENA_SERVICE must be ENA's dev server
(wwwdev.ebi.ac.uk); ENA discards test submissions after 24 hours. The test
fails rather than submit anything when ENA_SERVICE is not the dev server.

Requirements: java, ascp on PATH, tools/reposit/ena_cli/webin-cli.jar, and the
WEBIN_USER and WEBIN_USER_PASSWORD environment variables (or their *_FILE
variants). STUDY_ACCESSION and PRIMARY_ID must belong to that Webin account.

This is opt-in. A plain `pytest` skips it.

To execute these tests, run: $ pytest test/unit/ena_utils/test_webin_cli_aspera_external.py -m external -s
'''

import gzip
import shutil
import subprocess
import uuid
from pathlib import Path
from unittest import mock

import pytest

from common.lookup.lookup import ENA_CLI
from common.repositories.ena import submission
from common.repositories.ena.upload.webin_upload_area import (
    webin_cli_test_upload_folder,
)
from common.repositories.ena.validation_messages import MESSAGES
from test.unit.ena_utils.webin_upload_area import (  # noqa: F401 (fixture)
    delete_uploads_afterwards,
)

# -- Fill these in --

# A study (PRJEB...) owned by the Webin account, and an assembly (GCA with
# version) whose sequence names match the GFF3 file below
STUDY_ACCESSION = 'PRJEB101635'  # Study for Golden Jackal genome annotation
PRIMARY_ID = 'GCA_977927465.2'
GFF3_FILE = 'test/test_files/test_annotation_mcanaur2_v2.gff3.gz'

# --

REPO_ROOT = Path(__file__).resolve().parents[3]

pytestmark = pytest.mark.external


@pytest.fixture(autouse=True)
def only_when_asked_for(request):
    # pytest.ini's testpaths makes a bare `pytest` collect this file, so skip
    # unless the run explicitly selected external tests
    markexpr = request.config.option.markexpr or ''
    if 'external' not in markexpr or 'not external' in markexpr:
        pytest.skip('External test: run with -m external')
    if not shutil.which('java'):
        pytest.skip('java is not installed')
    if not shutil.which('ascp'):
        pytest.skip('ascp is not on PATH')
    if not Path(ENA_CLI).is_file():
        pytest.skip(f'Webin-CLI jar not found at {ENA_CLI}')
    if not (submission.user_token and submission.pass_word):
        pytest.skip('WEBIN_USER and WEBIN_USER_PASSWORD are not set')
    if 'dev' not in (submission.ena_service or ''):
        pytest.fail(
            'This test submits to ENA: set ENA_SERVICE to the dev server '
            '(wwwdev.ebi.ac.uk) so that Webin-CLI runs with -test'
        )
    if not (REPO_ROOT / GFF3_FILE).is_file():
        pytest.fail(f'GFF3 file not found: {REPO_ROOT / GFF3_FILE}')


@pytest.fixture
def helper():
    '''An EnaSubmissionHelper using COPO's Webin account, without the database.'''
    helper = submission.EnaSubmissionHelper.__new__(submission.EnaSubmissionHelper)
    helper.user_token = submission.user_token
    helper.pass_word = submission.pass_word
    helper.logging_debug = mock.Mock()
    return helper


def write_manifest(work_dir, name):
    '''Write an annotation manifest as submit_decoupled_annotation_with_webin_cli does.'''
    gff3 = work_dir / 'annotation.gff3.gz'
    # ENA needs a new NAME each time; also give the file new content so that
    # Webin-CLI uploads it rather than finding it already uploaded
    data = gzip.decompress((REPO_ROOT / GFF3_FILE).read_bytes())
    gff3.write_bytes(gzip.compress(data + f'# {uuid.uuid4().hex}\n'.encode()))

    manifest = work_dir / 'manifest.txt'
    manifest.write_text(
        '\n'.join(
            [
                f'NAME\t{name}',
                f'STUDY\t{STUDY_ACCESSION}',
                'ANALYSIS_TYPE\tDECOUPLED_ANNOTATION',
                f'PRIMARY_ID\t{PRIMARY_ID}',
                f'GFF3\t{gff3}',
                'DESCRIPTION\tCOPO Webin-CLI Aspera upload external test',
            ]
        )
        + '\n'
    )
    return manifest


def test_webin_cli_submits_with_aspera_upload(
    helper, tmp_path, delete_uploads_afterwards
):
    ascp_version = subprocess.run(
        ['ascp', '-A'], capture_output=True, text=True
    ).stdout.splitlines()
    print(f'\nascp on PATH: {shutil.which("ascp")}\n' + '\n'.join(ascp_version[:2]))

    # Same 'title_id' form as ena_annotation, so the upload folder is
    # COPO_external_test_copo_test_aspera_<hex>, like the annotation test's
    name = f'COPO external test_copo_test_aspera_{uuid.uuid4().hex[:12]}'
    manifest = write_manifest(tmp_path, name)
    delete_uploads_afterwards.append(webin_cli_test_upload_folder('annotation', name))

    return_code, output = helper._run_webin_cli_command(
        manifest, 'annotation', 'validate', tmp_path, use_aspera=True
    )
    assert return_code == 0, f'-validate failed, so nothing was uploaded:\n{output}'

    # Aspera only: no FTP retry, so an Aspera failure fails this test
    return_code, output = helper._run_webin_cli_command(
        manifest, 'annotation', 'submit', tmp_path, use_aspera=True
    )
    print(f'\n-submit -ascp output:\n{output}')  # visible with -s

    assert (
        MESSAGES['aspera_upload_failed'] not in output
    ), f'Webin-CLI could not upload with Aspera:\n{output}'
    assert return_code == 0, f'-submit -ascp failed:\n{output}'
    assert 'ERZ' in output, f'No analysis accession in the output:\n{output}'

    commands = ' '.join(str(c.args[0]) for c in helper.logging_debug.call_args_list)
    assert ' -test ' in commands
    assert ' -submit -ascp' in commands
