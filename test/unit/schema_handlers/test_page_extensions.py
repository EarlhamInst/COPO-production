'''Unit tests for how schemas and profile types add to shared pages.

- A schema's handler can add JavaScript files to the schema's page
  (`page_scripts`) and say whether data files have to be uploaded before a
  manifest (`requires_data_files`).
- A profile type's hooks can add JavaScript files to the Work profiles page
  (`get_profile_page_scripts`).
'''

from unittest import mock

import pytest
from django.template.loader import get_template

from common.schemas.schema_handlers.base import SchemaHandler
from src.apps.copo_core import profile_type_hooks
from src.apps.copo_core.profile_type_hooks import (
    ProfileTypeHooks,
    get_all_profile_page_scripts,
    register_profile_type_hooks,
)
from src.apps.copo_single_cell_submission import views
from src.apps.copo_single_cell_submission.utils.SingleCellSchemasHandler import (
    SingleCellSchemasHandler,
)
from test.unit.single_cell.test_component_descriptions import undecorated_view


class OwnPageHandler(SingleCellSchemasHandler):
    page_scripts = ('copo/js/my_schema.js',)
    requires_data_files = False


def page_context(handler_class):
    with mock.patch.object(views, 'Profile'), mock.patch.object(
        views, 'Schemas'
    ) as schemas, mock.patch.object(views, 'Singlecell'), mock.patch.object(
        views.Component, 'objects'
    ), mock.patch.object(
        views, 'get_schema_class', return_value=handler_class
    ), mock.patch.object(
        views, 'render'
    ) as render:
        schemas.return_value.get_checklists.return_value = {}
        undecorated_view()(mock.MagicMock(session={}), 'MY_SCHEMA', 'p1', 'my_schema')
    return render.call_args.args[2]


# --- Schema page ---


def test_a_schemas_page_has_no_scripts_of_its_own_and_asks_for_data_files_by_default():
    assert SchemaHandler.page_scripts == ()
    assert SchemaHandler.requires_data_files is True

    context = page_context(SingleCellSchemasHandler)

    assert context['page_scripts'] == []
    assert context['requires_data_files'] is True


def test_a_schema_can_add_scripts_to_its_page_and_not_ask_for_data_files():
    context = page_context(OwnPageHandler)

    assert context['page_scripts'] == ['copo/js/my_schema.js']
    assert context['requires_data_files'] is False


@pytest.mark.parametrize(
    'template',
    ['copo/copo_single_cell.html', 'copo/profile/copo_profile_index.html'],
)
def test_the_pages_templates_still_compile(template):
    get_template(template)


# --- Work profiles page ---


class FirstHooks(ProfileTypeHooks):
    def get_profile_page_scripts(self):
        return ['copo/js/first.js', 'copo/js/shared.js']


class SecondHooks(ProfileTypeHooks):
    def get_profile_page_scripts(self):
        return ['copo/js/shared.js', 'copo/js/second.js']


def test_profile_types_add_no_scripts_to_the_work_profiles_page_by_default():
    assert ProfileTypeHooks().get_profile_page_scripts() == []

    with mock.patch.dict(profile_type_hooks.PROFILE_TYPE_HOOKS, clear=True):
        assert get_all_profile_page_scripts() == []


def test_the_work_profiles_page_loads_each_profile_types_scripts_once_in_order():
    with mock.patch.dict(profile_type_hooks.PROFILE_TYPE_HOOKS, clear=True):
        register_profile_type_hooks('first', FirstHooks)
        register_profile_type_hooks('second', SecondHooks)

        assert get_all_profile_page_scripts() == [
            'copo/js/first.js',
            'copo/js/shared.js',
            'copo/js/second.js',
        ]
