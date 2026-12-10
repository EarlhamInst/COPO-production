'''Unit tests for the hooks that let a profile type change shared pages and tasks.

Shared code asks the hooks of a profile's type (`get_profile_type_hooks`)
rather than checking for particular profile types itself. The defaults change
nothing, and a profile type listed in `PROFILE_TYPE_HOOKS` overrides only the
hooks it needs. `FakeHooks` below stands in for such a profile type.
'''

from unittest import mock

import pytest

import pandas as pd
from bson import ObjectId

from common.exceptions.ServiceUnavailableError import ServiceUnavailableError
from common.schemas.schema_handlers.base import SchemaHandler
from src.apps.copo_core import broker_da as broker_module
from src.apps.copo_core import profile_type_hooks, utils
from src.apps.copo_sample import views as sample_views
from src.apps.copo_core.profile_type_hooks import (
    ProfileTypeHooks,
    get_all_profile_card_fields,
    get_profile_type_hooks,
)
from src.apps.copo_single_cell_submission.utils.validator import (
    SingleCellSchemaValidators,
)
from src.apps.copo_single_cell_submission.utils.validator.SingleCellSchemaValidators import (
    IncorrectValueValidator,
    MandatoryValuesValidator,
)

SUCCESS = {'status': 'success', 'message': ''}
ERROR = {'status': 'error', 'message': 'not allowed'}
PROFILE_ID = str(ObjectId())
PROFILE = {'_id': ObjectId(PROFILE_ID), 'type': 'fake', 'title': 'Wheat'}


class FakeHooks(ProfileTypeHooks):
    def can_create_profile(self, user):
        return False

    def get_profile_card_fields(self):
        return ['fake_field']

    def check_sample_submission(self, profile, sample_ids):
        return ERROR

    def check_blank_sample_manifest(self, profile, request_data):
        return ERROR

    def get_blank_sample_manifest_row_limit(self, profile, request_data):
        if request_data.get('group') == 'full':
            return None, 'No samples are left to upload'
        return 3, ''

    def submit_lims_manifest(self, profile, study_id):
        return {'status': 'success', 'message': f'submitted {study_id}'}

    def get_linked_biosamples(self, profile):
        return [{'biosampleAccession': 'SAMEA1', 'taxon_id': '4565'}]

    def get_missing_value_message(self, component, field_name):
        return 'Fake message' if field_name == 'sample_return' else ''


def with_fake_hooks():
    # Only the fake profile type has hooks, whichever profile types register them
    return mock.patch.dict(
        profile_type_hooks.PROFILE_TYPE_HOOKS,
        {'fake': f'{__name__}.FakeHooks'},
        clear=True,
    )


# --- Finding a profile type's hooks ---


def test_profile_types_without_hooks_get_the_defaults():
    for profile_type in ['genomics', 'biodata', '', None]:
        assert type(get_profile_type_hooks(profile_type)) is ProfileTypeHooks


def test_a_listed_profile_type_gets_its_own_hooks():
    with with_fake_hooks():
        assert type(get_profile_type_hooks(' FAKE ')) is FakeHooks


@pytest.mark.parametrize('hooks_class', [FakeHooks, f'{__name__}.FakeHooks'])
def test_an_app_registers_its_profile_types_hooks_by_class_or_dotted_path(
    hooks_class,
):
    with mock.patch.dict(profile_type_hooks.PROFILE_TYPE_HOOKS, clear=True):
        profile_type_hooks.register_profile_type_hooks(' My_Type ', hooks_class)

        assert type(get_profile_type_hooks('my_type')) is FakeHooks
        assert get_all_profile_card_fields() == ['fake_field']


def test_the_defaults_change_nothing():
    hooks = ProfileTypeHooks()

    assert hooks.can_create_profile(user=None) is True
    assert hooks.get_profile_card_fields() == []
    assert hooks.get_profile_card(PROFILE) == {'details': [], 'data_attributes': {}}
    assert hooks.get_sample_page_context(PROFILE) == {}
    assert hooks.check_blank_sample_manifest(PROFILE, {}) == SUCCESS
    assert hooks.get_blank_sample_manifest_row_limit(PROFILE, {}) == (None, '')
    assert hooks.prepare_sample_upload(PROFILE, {}) == {
        'validators': [],
        'new_sample_fields': {},
        'error': '',
    }
    assert hooks.check_sample_submission(PROFILE, ['s1']) == SUCCESS
    assert hooks.get_linked_biosamples(PROFILE) == []
    assert hooks.get_missing_value_message('study', 'study_id') == ''


def test_by_default_a_shared_profile_cannot_be_joined_or_submitted_to_a_lims():
    hooks = ProfileTypeHooks()

    assert hooks.join_shared_profile(PROFILE, 'token1')['status'] == 'error'
    assert hooks.submit_lims_manifest(PROFILE, 'STUDY1')['status'] == 'error'


def test_profile_cards_load_the_fields_any_profile_type_reads():
    with with_fake_hooks():
        assert get_all_profile_card_fields() == ['fake_field']


# --- Work profiles page ---


def test_profile_types_whose_hooks_refuse_the_user_are_not_offered():
    profile_types = [
        mock.Mock(type='genomics', description='Genomics', is_deprecated=False, is_permission_required=False),
        mock.Mock(type='fake', description='Fake', is_deprecated=False, is_permission_required=False),
    ]
    user = mock.Mock()
    user.groups.filter.return_value.values_list.return_value = []
    with with_fake_hooks(), mock.patch.object(utils, 'ProfileType') as profile_type:
        profile_type.objects.all.return_value = profile_types
        options = utils.get_all_profile_types_for_options_for_user(user)

    assert options == [{'value': 'genomics', 'label': 'Genomics'}]


# --- Broker tasks ---


def broker(request_dict=None):
    return broker_module.BrokerDA(
        context={},
        component='sample',
        profile_id=PROFILE_ID,
        target_ids=['s1'],
        request_dict=request_dict or {},
    )


def test_a_sample_submission_that_the_profile_type_refuses_is_not_submitted():
    with with_fake_hooks(), mock.patch.object(
        broker_module, 'DAComponent'
    ), mock.patch.object(broker_module, 'Profile') as profile_da, mock.patch.object(
        broker_module, 'copo_sample'
    ) as copo_sample:
        profile_da.return_value.get_record.return_value = PROFILE
        feedback = broker().do_submit_sample()['action_feedback']

    assert feedback == ERROR
    copo_sample.submit_sample.assert_not_called()


def test_a_lims_manifest_is_submitted_by_the_profile_type():
    with with_fake_hooks(), mock.patch.object(
        broker_module, 'DAComponent'
    ), mock.patch.object(broker_module, 'Profile') as profile_da, mock.patch.object(
        broker_module, 'copo_single_cell'
    ) as copo_single_cell:
        profile_da.return_value.get_record.return_value = PROFILE
        context = broker({'study_id': 'STUDY1'}).do_submit_lims_sapio()

    assert context['action_feedback'] == {'status': 'success', 'message': 'submitted STUDY1'}
    copo_single_cell.generate_singlecell_record.assert_called_once()


def test_a_lims_manifest_is_not_submitted_for_profile_types_without_a_lims():
    with mock.patch.object(broker_module, 'DAComponent'), mock.patch.object(
        broker_module, 'Profile'
    ) as profile_da, mock.patch.object(broker_module, 'copo_single_cell') as copo_single_cell:
        profile_da.return_value.get_record.return_value = {**PROFILE, 'type': 'genomics'}
        context = broker({'study_id': 'STUDY1'}).do_submit_lims_sapio()

    assert context['action_feedback']['status'] == 'error'
    copo_single_cell.generate_singlecell_record.assert_not_called()


def test_a_service_error_can_be_subclassed_by_an_app():
    class LIMSUnavailable(ServiceUnavailableError):
        pass

    assert isinstance(LIMSUnavailable('Sapio timed out'), ServiceUnavailableError)


# --- Single-cell manifest validation ---


def validate(validator_class, data, schema, profile_type='fake'):
    with with_fake_hooks(), mock.patch.object(
        SingleCellSchemaValidators, 'Sample'
    ) as sample, mock.patch.object(
        SingleCellSchemaValidators, 'Profile'
    ) as profile_da, mock.patch.object(SingleCellSchemaValidators, 'session') as ena:
        sample.return_value.get_all_records_columns.return_value = []
        profile_da.return_value.get_record.return_value = {**PROFILE, 'type': profile_type}
        errors, _, flag, _ = validator_class(
            profile_id=PROFILE_ID,
            fields=[],
            data=pd.DataFrame(data),
            errors=[],
            warnings=[],
            flag=True,
            schema=schema,
            component='study',
        ).validate()
    return errors, flag, ena, profile_da


MANDATORY_SCHEMA = {
    'study_id': {'mandatory': 'M', 'term_label': 'Study ID'},
    'sample_return': {'mandatory': 'M', 'term_label': 'Sample Return'},
}


def test_a_missing_value_gets_the_standard_message_by_default():
    errors, flag, _, _ = validate(
        MandatoryValuesValidator,
        {'study_id': ['S1'], 'sample_return': ['']},
        MANDATORY_SCHEMA,
        profile_type='genomics',
    )

    assert flag is False
    assert len(errors) == 1
    assert 'Sample Return' in errors[0]


def test_a_profile_type_can_give_its_own_missing_value_message():
    errors, flag, _, _ = validate(
        MandatoryValuesValidator,
        {'study_id': ['S1'], 'sample_return': ['']},
        MANDATORY_SCHEMA,
    )

    assert flag is False
    assert errors == ['Fake message']


def test_the_profile_is_not_read_when_no_value_is_missing():
    errors, flag, _, profile_da = validate(
        MandatoryValuesValidator,
        {'study_id': ['S1'], 'sample_return': ['Yes']},
        MANDATORY_SCHEMA,
    )

    assert (errors, flag) == ([], True)
    profile_da.return_value.get_record.assert_not_called()


BIOSAMPLE_SCHEMA = {
    'biosampleAccession': {
        'term_name': 'biosampleAccession',
        'term_label': 'Biosample Accession',
        'term_type': 'BIOSAMPLEACCESSION_FIELD',
    },
    'taxon_id': {
        'term_name': 'taxon_id',
        'term_label': 'NCBI Taxon ID',
        'term_type': 'BIOSAMPLEACCESSION_EXT_FIELD',
    },
}


def test_a_biosample_linked_by_the_profile_type_is_accepted_without_asking_ena():
    errors, flag, ena, _ = validate(
        IncorrectValueValidator,
        [{'biosampleAccession': 'SAMEA1', 'taxon_id': '4565'}],
        BIOSAMPLE_SCHEMA,
    )

    assert (errors, flag) == ([], True)
    ena.get.assert_not_called()


def test_the_taxon_id_of_a_linked_biosample_must_match():
    errors, flag, _, _ = validate(
        IncorrectValueValidator,
        [{'biosampleAccession': 'SAMEA1', 'taxon_id': '9606'}],
        BIOSAMPLE_SCHEMA,
    )

    assert flag is False
    assert len(errors) == 1
    assert '9606' in errors[0] and 'SAMEA1' in errors[0]


# --- Blank manifests and manifest uploads ---


def test_a_blank_sample_manifest_check_asks_the_profile_type():
    with with_fake_hooks(), mock.patch.object(
        broker_module, 'DAComponent'
    ), mock.patch.object(broker_module, 'Profile') as profile_da:
        profile_da.return_value.get_record.return_value = PROFILE
        broker_da = broker()
        broker_da.component = 'general_sample'
        feedback = broker_da.do_check_blank_manifest()['action_feedback']

    assert feedback == ERROR


@pytest.mark.parametrize(
    'task, hook', [
        ('do_check_blank_manifest', 'check_blank_manifest'),
        ('do_check_manifest_upload', 'check_manifest_upload'),
    ],
)
def test_a_schema_manifest_check_asks_the_schemas_handler(task, hook):
    with mock.patch.object(broker_module, 'DAComponent'), mock.patch.object(
        broker_module, 'Profile'
    ) as profile_da, mock.patch.object(broker_module, 'get_schema_class') as get_schema_class:
        profile_da.return_value.get_record.return_value = PROFILE
        getattr(get_schema_class.return_value.return_value, hook).return_value = ERROR
        broker_da = broker({'schema_name': 'COPO_SINGLE_CELL'})
        broker_da.component = 'singlecell'
        feedback = getattr(broker_da, task)()['action_feedback']

    assert feedback == ERROR
    assert get_schema_class.call_args.args[0] == 'COPO_SINGLE_CELL'


def test_by_default_a_schemas_page_and_manifests_are_not_changed():
    handler = SchemaHandler()

    assert handler.get_page_context(PROFILE, []) == {}
    assert handler.check_blank_manifest(PROFILE, {}) == SUCCESS
    assert handler.check_manifest_upload(PROFILE, {}) == SUCCESS


def undecorated(view):
    # The view without its `login_required` and `web_page_access_checker` decorators
    view = view.__wrapped__
    return next(
        cell.cell_contents
        for cell in view.__closure__
        if callable(cell.cell_contents) and cell.cell_contents.__name__ == 'download_blank_manifest'
    )


def download_blank_manifest(group=''):
    request = mock.Mock(GET={'group': group})
    with with_fake_hooks(), mock.patch.object(
        sample_views, 'Profile'
    ) as profile_da, mock.patch.object(
        sample_views, 'EnaChecklist'
    ) as checklist_da, mock.patch.object(sample_views, 'write_manifest') as write_manifest:
        profile_da.return_value.get_record.return_value = PROFILE
        checklist_da.return_value.get_checklist.return_value = {'primary_id': 'ERC000011'}
        response = undecorated(sample_views.download_blank_manifest)(
            request, PROFILE_ID, 'ERC000011'
        )
    return response, write_manifest


def test_a_blank_sample_manifest_has_the_profile_types_row_limit():
    response, write_manifest = download_blank_manifest()

    assert response.status_code == 200
    assert write_manifest.call_args.kwargs['editable_row_count'] == 3


def test_a_blank_sample_manifest_that_the_profile_type_refuses_is_not_downloaded():
    response, write_manifest = download_blank_manifest(group='full')

    assert response.status_code == 400
    assert response.content == b'No samples are left to upload'
    write_manifest.assert_not_called()
