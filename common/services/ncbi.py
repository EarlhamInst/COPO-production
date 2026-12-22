# NCBI's Entrez API (via Biopython)
import http.client
import time
import urllib.error

from Bio import Entrez

from common.utils.logger import logger


# NCBI's load balancer intermittently drops idle TCP connections, which
# surfaces as RemoteDisconnected/URLError from Bio.Entrez. A small retry
# with backoff is enough to absorb the transient drops and stops a whole
# manifest validation from failing on the first blip.
def entrez_call(fn, **kwargs):
    last_exc = None
    for attempt in range(3):
        try:
            return Entrez.read(fn(**kwargs))
        except (
            http.client.RemoteDisconnected,
            urllib.error.URLError,
            ConnectionError,
        ) as e:
            last_exc = e
            logger.error(f"Entrez {fn.__name__} attempt {attempt+1} failed: {e}")
            time.sleep(0.5 * (attempt + 1))
    raise last_exc
