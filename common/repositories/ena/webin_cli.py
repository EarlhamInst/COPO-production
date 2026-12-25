import re
import shlex
import shutil
import subprocess
from pathlib import Path

from common.lookup.lookup import ENA_CLI
from common.repositories.ena.webin_requests import (
    WEBIN_CLI_PASSWORD_OPTION,
    webin_cli_env,
)
from common.utils.logger import logger

WEBIN_CLI_REPORT_LINE_PREFIXES = ('ERROR', 'WARNING')
WEBIN_CLI_MAX_MEMORY = '6144m'


def build_webin_cli_command(
    user,
    manifest_path,
    context,
    action,
    output_dir=None,
    use_aspera=True,
    test=False,
    max_memory=WEBIN_CLI_MAX_MEMORY,
):
    # The Webin-CLI command as a list of arguments, to run without a shell.
    # The password is not on the command line, see `WEBIN_CLI_PASSWORD_OPTION`.
    cmd = ['java', f'-Xmx{max_memory}', '-jar', ENA_CLI, '-username', user]
    cmd.append(WEBIN_CLI_PASSWORD_OPTION)
    if test:
        cmd.append('-test')
    cmd += ['-context', context, '-manifest', str(manifest_path)]
    if output_dir:
        cmd += ['-outputDir', str(output_dir)]
    cmd.append(f'-{action}')  # 'validate' or 'submit'
    if use_aspera:
        cmd.append('-ascp')
    return cmd


def run_webin_cli_command(
    user, password, manifest_path, context, action, log=None, **options
):
    """Run Webin-CLI once, and return (return code, output).

    `options` are those of `build_webin_cli_command`. `log` is called with the
    command and then the output (default: `logger.debug`); neither holds the password.
    """
    log = log or logger.debug
    cmd = build_webin_cli_command(user, manifest_path, context, action, **options)
    log(shlex.join(cmd))
    try:
        output = subprocess.check_output(
            cmd, stderr=subprocess.STDOUT, env=webin_cli_env(password)
        ).decode('ascii', errors='replace')
        return_code = 0
    except subprocess.CalledProcessError as cpe:
        return_code = cpe.returncode
        output = (
            (cpe.output or b'').decode('ascii', errors='replace')
            + ' ERROR return code '
            + str(cpe.returncode)
        )
    except OSError as e:
        # e.g. java is not installed
        return_code = -1
        output = f'Webin-CLI could not be run: {e}'
    log(output)
    return return_code, output


def get_webin_cli_report(output_dir):
    '''Return the errors and warnings from every Webin-CLI report under output_dir.

    Webin-CLI writes '<manifest>.report' next to the manifest for manifest errors
    and '<outputDir>/<context>/<name>/validate/*.report' for file validation errors.

    Searching the whole folder finds both, without guessing the newest '<name>'
    folder so `output_dir` should hold one submission only.
    '''
    lines = []
    for report_path in sorted(Path(output_dir).rglob('*.report')):
        report_text = report_path.read_text(errors='replace')
        lines.extend(
            line
            for line in report_text.splitlines()
            if line.startswith(WEBIN_CLI_REPORT_LINE_PREFIXES)
        )
    return '<br>'.join(lines)


def submit_decoupled_annotation_with_webin_cli(
    helper, name, study, primary_id, gff3_path, description, work_dir
):
    # Validate, then submit, one GFF3 annotation of an assembly with
    # Webin-CLI via `-context annotation`
    work_dir = Path(work_dir)
    shutil.rmtree(work_dir, ignore_errors=True)
    work_dir.mkdir(parents=True, exist_ok=True)

    manifest_path = work_dir / 'manifest.txt'
    manifest_path.write_text(
        '\n'.join(
            [
                f'NAME\t{name}',
                f'STUDY\t{study}',
                'ANALYSIS_TYPE\tDECOUPLED_ANNOTATION',
                f'PRIMARY_ID\t{primary_id}',
                f'GFF3\t{gff3_path}',
                f'DESCRIPTION\t{description}',
            ]
        )
        + '\n'
    )

    return_code, output = helper.run_webin_cli(
        manifest_path, 'annotation', 'validate', output_dir=work_dir
    )
    if return_code == 0:
        return_code, output = helper.run_webin_cli(
            manifest_path, 'annotation', 'submit', output_dir=work_dir
        )

    match = re.search(r'ERZ\d+', output) if return_code == 0 else None
    if match:
        return match.group(0), ''

    report = get_webin_cli_report(work_dir)
    return '', f'{output}<br>{report}' if report else output
