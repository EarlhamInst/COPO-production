'''Unit tests for the image paths that 'View images' shows for samples.

Paths that already began with '/' were given a second one. A browser reads
'//media/...' as a website named 'media' so, the images didn't load.

To execute these tests, run: $ pytest test/unit/dal/test_sample_image_paths.py
'''

from unittest import mock

import pytest

from common.dal.copo_da import DataFile


def get_paths(file_location):
    with mock.patch.object(DataFile, 'get_collection_handle') as handle, mock.patch(
        'common.dal.sample_da.Sample'
    ) as sample:
        # Images of samples that ENA hasn't accepted are only stored in COPO
        sample.return_value.get_by_field.return_value = [{'sample_type': 'erga'}]
        handle.return_value.find.return_value = [{'file_location': file_location}]
        return DataFile().get_image_file_names_by_specimen_id(['S1'])


@pytest.mark.parametrize(
    'file_location, path',
    [
        ('/media/sample_images/S1-1.jpg', '/media/sample_images/S1-1.jpg'),
        ('media/sample_images/S1-1.jpg', '/media/sample_images/S1-1.jpg'),
        ('https://example.org/media/S1-1.jpg', 'https://example.org/media/S1-1.jpg'),
    ],
)
def test_image_paths_can_be_opened_by_a_browser(file_location, path):
    assert get_paths(file_location) == [path]
