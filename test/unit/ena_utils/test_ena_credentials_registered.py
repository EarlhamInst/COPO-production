'''Unit test that ENA's credential provider is registered.

Providers register themselves when their module is imported so
common/repositories/base/__init__.py must import ENA's.

NB: The import in the file might look unused but it is not
so, don't remove it. Without it, submissions and file transfers
to ENA fail with
"No credential provider registered for repository 'ena'".

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_credentials_registered.py
'''

import subprocess
import sys

from django.conf import settings

# Imports only what the submission code imports
SCRIPT = '''
from common.repositories import base

print(type(base.get_provider('ena')).__name__)
'''


def test_ena_credential_provider_is_registered():
    # A new process is needed because another test may have already imported
    # ENA's credentials module, which would hide a missing registration
    result = subprocess.run(
        [sys.executable, '-c', SCRIPT],
        cwd=settings.BASE_DIR,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        'ENA has no registered credential provider. Check that '
        'common/repositories/base/__init__.py imports '
        f'common.repositories.ena.credentials.\n{result.stderr}'
    )
    assert result.stdout.split()[-1] == 'EnaCredentialProvider'
