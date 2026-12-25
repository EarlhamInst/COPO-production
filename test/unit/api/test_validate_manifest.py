'''
To execute these tests, run: $ pytest test/unit/api/test_validate_manifest.py
'''

from io import BytesIO
from types import SimpleNamespace
from unittest import mock

import pandas
from django.core.files.uploadedfile import SimpleUploadedFile
from rest_framework.test import APIRequestFactory, force_authenticate

from src.apps.api.views import sample as sample_views


def test_uploaded_manifest_is_queued_for_validation():
    data = pandas.DataFrame({'SPECIMEN_ID': ['S1']})
    spreadsheet = mock.Mock(data=data)
    spreadsheet.load_manifest.return_value = True

    request = APIRequestFactory().post(
        '/api/manifest/validate',
        {'profile_id': 'p1', 'file': SimpleUploadedFile('manifest.xlsx', b'x')},
        format='multipart',
    )
    force_authenticate(request, user=SimpleNamespace(id=7, is_authenticated=True))

    with (
        mock.patch.object(sample_views, 'DtolSpreadsheet', return_value=spreadsheet),
        mock.patch.object(sample_views, 'ValidationQueue') as queue,
        mock.patch.object(sample_views, 'APIValidationReport') as report,
    ):
        insert = report.return_value.get_collection_handle.return_value.insert_one
        insert.return_value.inserted_id = 'r1'
        response = sample_views.APIValidateManifest.as_view()(request)

    assert response.status_code == 200
    assert response.data == {'validation_report_id': 'r1'}

    update = queue.return_value.get_collection_handle.return_value.update_one
    query, change = update.call_args.args
    queued = change['$set']
    assert query == {'profile_id': 'p1'}
    assert queued['report_id'] == 'r1'
    # The validation task needs the user's ID
    assert queued['user_id'] == 7
    assert queued['time_added'].tzinfo is None
    assert pandas.read_pickle(BytesIO(queued['manifest_data'])).equals(data)
