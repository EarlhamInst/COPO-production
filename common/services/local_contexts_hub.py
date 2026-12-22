# Local Contexts Hub: Traditional Knowledge and Biocultural notices and labels
import json

import requests

LOCAL_CONTEXTS_HUB_TIMEOUT = 30  # Seconds


def query_local_contexts_hub(project_id):
    lch_url = 'https://localcontextshub.org/api/v1/projects/' + project_id
    resp = requests.get(lch_url, timeout=LOCAL_CONTEXTS_HUB_TIMEOUT)
    j_resp = json.loads(resp.content)
    print(j_resp)
    return j_resp
