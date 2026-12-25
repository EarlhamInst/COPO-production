# Read-only lookups against ENA's Webin reporting API (ENA_ENDPOINT_REPORT)
from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import webin_requests as ena_requests
from common.utils.helpers import get_env
from common.utils.logger import logger

FILE_STATUS_UNAVAILABLE = 'Cannot get file processing result from ENA'


def _default_credentials():
    webin_user = get_env('WEBIN_USER')
    return webin_user.split('@')[0], get_env('WEBIN_USER_PASSWORD')


def account_login(submission):
    # Return the login of a submission's Webin account as keyword arguments for the
    # functions below or {} (COPO's login) if it is COPO's, not known or not available.
    try:
        credentials = ena_accounts.resolve(submission, look_up=False)
    except Exception as e:
        logger.exception(e)
        return dict()
    if not credentials:
        return dict()
    return dict(
        user_token=credentials['user_token'], pass_word=credentials['password']
    )


def _report_url(path):
    return f"{get_env('ENA_ENDPOINT_REPORT')}{path}"


def _file_status_line(report):
    return (
        report.get('fileName')
        + ' : '
        + report.get('archiveStatus')
        + ' : '
        + report.get('releaseStatus')
    )


def get_run_files_status(accession_no, user_token=None, pass_word=None):
    '''Return the archive/release status of a run's files as HTML.

    One "fileName : archiveStatus : releaseStatus" line per file, joined
    with <br/>. Returns '' if ENA has no files for the run, or
    FILE_STATUS_UNAVAILABLE if ENA returned an error.
    '''
    if not (user_token and pass_word):
        user_token, pass_word = _default_credentials()

    try:
        response = ena_requests.get(
            _report_url(f'run-files/{accession_no}?format=json'),
            user_token,
            pass_word,
            headers={'Accept': '/'},
        )
        if response.status_code != 200:
            logger.error(f'{response.status_code}:{response.text}')
            return FILE_STATUS_UNAVAILABLE

        lines = [
            _file_status_line(r['report']) for r in response.json() if r.get('report')
        ]
        return '<br/>'.join(lines)
    except Exception as e:
        logger.exception(e)
        return ''


def get_analysis_files_status_by_project(
    project_accession, analysis_type, user_token=None, pass_word=None
):
    '''Return {analysis_id: HTML file status} for a project's analyses of one type.

    Lines are formatted as in get_run_files_status. Returns {} if ENA
    returned an error.
    '''
    if not (user_token and pass_word):
        user_token, pass_word = _default_credentials()

    result_map = dict()
    try:
        response = ena_requests.get(
            _report_url(f'analysis-files/{project_accession}?format=json'),
            user_token,
            pass_word,
            headers={'Accept': '/'},
        )
        if response.status_code != 200:
            logger.error(f'{response.status_code}:{response.text}')
            return result_map

        for r in response.json():
            report = r.get('report', {})
            if report and report['analysisType'] == analysis_type:
                result = result_map.get(report['id'], '')
                if result:
                    result += '<br/>'
                result_map[report['id']] = result + _file_status_line(report)
    except Exception as e:
        logger.exception(e)
    return result_map


def get_study_status(user_token=str(), pass_word=str(), project_accession=str()):
    '''Return ENA's report for a study (project) as a list, or [] on error.'''
    try:
        response = ena_requests.get(
            _report_url(f'projects/{project_accession}'),
            user_token,
            pass_word,
            headers={'accept': '*/*'},
            params=(('format', 'json'), ('max-results', '1')),
        )
    except Exception as e:
        logger.error('API call error ' + str(e))
        return list()

    if response.status_code != 200:
        logger.error(
            f'Error fetching study status for {project_accession}: '
            f'{response.status_code} {response.text}'
        )
        return list()

    return response.json()
