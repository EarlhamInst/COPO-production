# Unit tests for making users aware which repository each data file will be submitted to.
#
# To execute these tests, run: $ pytest test/unit/utils/test_repository_files_note.py

from common.schemas.utils.data_utils import render_repository_files_note

FILES_BY_REPOSITORY = {
    'ena': {'label': 'ENA', 'files': ['Read 1 file', 'Read 2 file']},
    'zenodo': {'label': 'Zenodo', 'files': ['Index 1 file']},
}


def test_note_lists_the_repository_files_first_then_the_other_repositories():
    assert render_repository_files_note(FILES_BY_REPOSITORY, 'ena') == (
        'Data files submitted to <strong>ENA</strong>: '
        '<ul><li>Read 1 file</li><li>Read 2 file</li></ul>'
        'Data files submitted separately to <strong>Zenodo</strong>: '
        '<ul><li>Index 1 file</li></ul>'
    )


def test_note_for_a_repository_without_data_files_only_lists_the_others():
    note = render_repository_files_note(
        {'zenodo': FILES_BY_REPOSITORY['zenodo']}, 'ena'
    )

    assert (
        note
        == 'Data files submitted separately to <strong>Zenodo</strong>: <ul><li>Index 1 file</li></ul>'
    )


def test_file_labels_are_escaped():
    note = render_repository_files_note(
        {'ena': {'label': 'ENA', 'files': ['<b>file</b>']}}, 'ena'
    )

    assert '&lt;b&gt;file&lt;/b&gt;' in note


def test_no_repository_files_give_an_empty_note():
    assert render_repository_files_note({}, 'ena') == ''
    assert render_repository_files_note(None, 'ena') == ''
