# ENA Webin HTTP requests
import os

import requests

ENA_REQUEST_TIMEOUT = (30, 300)  # Seconds to wait for connection and response
WEBIN_CLI_PASSWORD_ENV = 'WEBIN_CLI_PASSWORD'
WEBIN_CLI_PASSWORD_OPTION = f'-passwordEnv={WEBIN_CLI_PASSWORD_ENV}'


def post_xml_files(url, user, password, xml_files, timeout=ENA_REQUEST_TIMEOUT):
    files = {}
    try:
        for name, path in xml_files.items():
            files[name] = (os.path.basename(path), open(path, 'rb'), 'application/xml')
        return requests.post(url, auth=(user, password), files=files, timeout=timeout)
    finally:
        for _, handle, _ in files.values():
            handle.close()


def post_webin_xml(url, user, password, xml, timeout=ENA_REQUEST_TIMEOUT):
    # POST one WEBIN XML document (bytes, str or an open file) to ENA's v2
    # submit API like `ENA_V2_SERVICE_SYNC` or `ENA_V2_SERVICE_ASYNC`
    return requests.post(
        url, auth=(user, password), data={}, files={'file': xml}, timeout=timeout
    )


def post_submission_xml(url, user, password, xml, timeout=ENA_REQUEST_TIMEOUT):
    # POST a SUBMISSION XML document (e.g. a RELEASE action) to ENA's v1 submit API (ENA_SERVICE)
    return requests.post(
        url, auth=(user, password), data={}, files={'SUBMISSION': xml}, timeout=timeout
    )


def get(url, user, password, timeout=ENA_REQUEST_TIMEOUT, **kwargs):
    # This `requests` command is similar to the curl command -  `curl -u user:password url`.
    return requests.get(url, auth=(user, password), timeout=timeout, **kwargs)


def webin_cli_env(password):
    # Environment for a Webin-CLI process run with `WEBIN_CLI_PASSWORD_OPTION`.
    env = dict(os.environ)
    env[WEBIN_CLI_PASSWORD_ENV] = password
    return env
