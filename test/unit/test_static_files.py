'''
To execute these tests, run: $ pytest test/unit/test_static_files.py
'''

import pytest
from django.contrib.staticfiles import finders


@pytest.mark.parametrize(
    'path',
    [
        'copo/js/generic_handlers.js',  # in static/
        'assets/css/navbar.css',  # in static/
        'copo/js/copo_files.js',  # in an app's own static/ directory
        'admin/css/base.css',  # in a package's static/ directory
    ],
)
def test_runserver_finds_static_files(path):
    assert finders.find(path)


def test_collectstatic_does_not_copy_static_root_onto_itself():
    listed = {path for finder in finders.get_finders() for path, _ in finder.list([])}
    assert 'copo/js/copo_files.js' in listed
    assert 'copo/js/generic_handlers.js' not in listed
