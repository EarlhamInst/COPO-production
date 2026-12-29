'''Unit tests for the ascp command to upload data files to ENA with Aspera,
and for run_aspera_command, which runs ascp for every Aspera upload.

To execute these tests, run: $ pytest test/unit/ena_utils/test_aspera_upload_cmd.py
'''

import subprocess
from unittest import mock

import pytest

from common.repositories.ena.upload import file_transfer
from common.repositories.shared import aspera

FILE_PATHS = ['/copo/local_uploads/profile1/reads_1.fastq.gz', '/copo/r2.fq.gz']
WEBIN_USER = 'Webin-1@webin.ebi.ac.uk'
PASSWORD = 's3cret'


@pytest.fixture
def run_ascp():
    '''Run _transfer_via_aspera with ascp mocked; return (result, cmd, env).'''
    with mock.patch.object(
        aspera.subprocess, 'check_output', return_value=b'Completed'
    ) as check_output, mock.patch.object(
        file_transfer, '_notify_transfer_method'
    ), mock.patch.object(
        file_transfer, 'logger'
    ), mock.patch.object(
        aspera, 'logger'
    ):

        def run():
            result = file_transfer._transfer_via_aspera(
                'submission1/reads',
                FILE_PATHS,
                webin_user=WEBIN_USER,
                webin_password=PASSWORD,
            )
            call = check_output.call_args
            return result, call.args[0], call.kwargs['env']

        run.check_output = check_output
        yield run


def test_ascp_connects_on_port_22(run_ascp):
    _, cmd, _ = run_ascp()

    assert cmd[cmd.index('-P') + 1] == '22'


def test_ascp_does_not_offer_the_legacy_dsa_key(run_ascp):
    _, cmd, _ = run_ascp()

    assert '-i' not in cmd
    assert not any('asperaweb_id_dsa' in part for part in cmd)


def test_ascp_authenticates_with_the_webin_password_from_the_environment(run_ascp):
    _, cmd, env = run_ascp()

    assert env['ASPERA_SCP_PASS'] == PASSWORD
    assert PASSWORD not in ' '.join(cmd)


def test_ascp_uploads_every_file_to_the_remote_path(run_ascp):
    result, cmd, _ = run_ascp()

    assert result is True
    assert cmd[0].endswith('/bin/ascp')
    assert cmd[-len(FILE_PATHS) - 1 : -1] == FILE_PATHS
    assert cmd[-1] == f'{WEBIN_USER}:submission1/reads'


def test_failed_ascp_returns_false_so_ftp_is_tried(run_ascp):
    run_ascp.check_output.side_effect = subprocess.CalledProcessError(
        1, 'ascp', output=b'ascp: failed to authenticate, exiting.\n'
    )

    result, _, _ = run_ascp()

    assert result is False


def test_ascp_writes_its_log_to_the_output(run_ascp):
    _, cmd, _ = run_ascp()

    assert '-L-' in cmd


def test_ascp_timeout_returns_false_so_ftp_is_tried(run_ascp):
    run_ascp.check_output.side_effect = subprocess.TimeoutExpired('ascp', 1)

    result, _, _ = run_ascp()

    assert result is False


def test_run_aspera_command_adds_extra_options_before_the_sources():
    with mock.patch.object(
        aspera.subprocess, 'check_output', return_value=b'Completed'
    ) as check_output, mock.patch.object(aspera, 'logger'):
        return_code, output = file_transfer.run_ena_aspera_command(
            ['/data/a'],
            'user@host:upload',
            PASSWORD,
            port=33001,
            options=['-i', '/key'],
        )

    cmd = check_output.call_args.args[0]
    assert (return_code, output) == (0, 'Completed')
    assert cmd[cmd.index('-P') + 1] == '33001'
    assert cmd.index('-i') < cmd.index('/data/a')
    assert cmd[-2:] == ['/data/a', 'user@host:upload']


def test_run_aspera_command_reports_a_missing_ascp_as_a_failure():
    with mock.patch.object(
        aspera.subprocess, 'check_output', side_effect=FileNotFoundError('ascp')
    ), mock.patch.object(aspera, 'logger'):
        return_code, output = file_transfer.run_ena_aspera_command(
            FILE_PATHS, f'{WEBIN_USER}:path', PASSWORD
        )

    assert return_code == -1
    assert '`ascp` could not be run' in output
