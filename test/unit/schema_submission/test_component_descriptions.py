# Unit tests for the description shown in the `Getting started` section of a
# schema component's page like single-cell, LIMS, REMBI, ST FISH etc
#
# To execute these tests, run: $ pytest test/unit/schema_submission/test_component_descriptions.py

import importlib
import inspect
import os
from unittest import mock

from django.conf import settings

from src.apps.copo_core.management.commands import setup_profile_types
from src.apps.copo_core.management.commands.profile_components_description import (
    COMPONENTS_DESCRIPTION,
)
from src.apps.copo_schema_submission import views

migration = importlib.import_module(
    'src.apps.copo_core.migrations.0032_component_description'
)
# Fills in the description for the EDP LIMS integration page
edp_migration = importlib.import_module(
    'src.apps.copo_core.migrations.0033_merge_component_description_lims_integration'
)


def test_schema_components_have_a_description():
    assert set(COMPONENTS_DESCRIPTION) == {
        'singlecell',
        'lims_integration',
        'rembi',
        'stx_fish',
    }
    assert all(
        description.startswith('<p') for description in COMPONENTS_DESCRIPTION.values()
    )


def test_migration_fills_in_the_same_descriptions():
    assert {
        **migration.DESCRIPTIONS,
        **edp_migration.DESCRIPTIONS,
    } == COMPONENTS_DESCRIPTION


def test_setup_profile_types_loads_each_description():
    command = setup_profile_types.Command()
    command.stdout = mock.MagicMock()

    with mock.patch.object(setup_profile_types.Component, 'objects') as objects:
        objects.filter.return_value.update.return_value = 1
        command._set_component_descriptions()

    filtered = [call.kwargs['name'] for call in objects.filter.call_args_list]
    assert filtered == list(COMPONENTS_DESCRIPTION)
    updated = [
        call.kwargs['description']
        for call in objects.filter.return_value.update.call_args_list
    ]
    assert updated == list(COMPONENTS_DESCRIPTION.values())


def test_setup_profile_types_warns_about_a_missing_component():
    command = setup_profile_types.Command()
    command.stdout = mock.MagicMock()

    with mock.patch.object(setup_profile_types.Component, 'objects') as objects:
        objects.filter.return_value.update.return_value = 0
        command._set_component_descriptions()

    written = ' '.join(
        str(call.args[0]) for call in command.stdout.write.call_args_list
    )
    assert "Component 'singlecell' not found" in written


def undecorated_view():
    # `web_page_access_checker` does not use functools.wraps, so take the
    # view function from its closure
    access_checker = inspect.unwrap(views.copo_schema)
    [view] = [
        cell.cell_contents
        for cell in access_checker.__closure__
        if getattr(cell.cell_contents, '__name__', '') == 'copo_schema'
    ]
    return view


def render_page(ui_component, description):
    view = undecorated_view()
    with mock.patch.object(views, 'Profile'), mock.patch.object(
        views, 'Schemas'
    ) as schemas, mock.patch.object(views, 'SchemaRecords'), mock.patch.object(
        views.Component, 'objects'
    ) as objects, mock.patch.object(
        views, 'render'
    ) as render:
        schemas.return_value.get_checklists.return_value = {}
        objects.filter.return_value.values_list.return_value.first.return_value = (
            description
        )
        view(mock.MagicMock(session={}), 'COPO_IMAGE_REMBI', 'profile1', ui_component)

    return objects.filter.call_args.kwargs, render.call_args.args[2]


def test_page_gets_its_own_components_description():
    lookup, context = render_page('REMBI', '<p>REMBI</p>')

    assert lookup == {'name': 'rembi'}
    assert context['ui_component'] == 'rembi'
    assert context['component_description'] == '<p>REMBI</p>'


def test_page_without_a_component_defaults_to_single_cell():
    lookup, context = render_page('', None)

    assert lookup == {'name': 'singlecell'}
    assert context['component_description'] is None


def read(path):
    return open(os.path.join(settings.BASE_DIR, path)).read()


def test_template_renders_the_description_only_when_there_is_one():
    template = read('src/apps/copo_schema_submission/templates/copo/copo_schema.html')

    assert '{% if component_description %}' in template
    assert '{{ component_description|safe }}' in template


def test_hidden_message_blocks_and_their_javascript_are_gone():
    assert 'page-welcome-message-template' not in read(
        'src/apps/copo_core/templates/copo/components_template.html'
    )
    for path in [
        'static/copo/js/generic_handlers.js',
        'static/copo/js/generic_handlers_ext2.js',
    ]:
        assert 'addComponentMessage' not in read(path)
