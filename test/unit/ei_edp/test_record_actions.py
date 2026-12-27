"""
The EDP app registers the LIMS submission button's action
(`submit_lims_sapio`) itself, so COPO's own action list does not name it.

To execute these tests, run: $ pytest test/unit/ei_edp/test_record_actions.py
"""

from types import SimpleNamespace
from unittest import mock

from src.apps.copo_core.record_actions import get_record_action
from src.apps.ei_edp.utils import record_actions

EDP_PROFILE = {'_id': 'p1', 'type': 'ei_edp'}
SUCCESS = {'status': 'success', 'message': 'Submitted'}


def broker(profile_id='p1'):
    return SimpleNamespace(
        profile_id=profile_id,
        request_dict={'study_id': 'STUDY1', 'schema_records_checklist_id': 'C1'},
        context={},
    )


def submit(profile, result=SUCCESS):
    with mock.patch.object(record_actions, 'Profile') as profile_da, mock.patch.object(
        record_actions.edp_utils, 'submit_lims_manifest_to_sapio', return_value=result
    ) as sapio, mock.patch.object(record_actions, 'copo_schema') as copo_schema:
        profile_da.return_value.get_record.return_value = profile
        context = record_actions.submit_lims_sapio(broker())
    return context, sapio, copo_schema


def test_the_edp_app_registers_the_lims_submission():
    assert get_record_action('submit_lims_sapio') is record_actions.submit_lims_sapio


def test_an_edp_manifest_is_submitted_to_sapio_and_the_table_redraws():
    context, sapio, copo_schema = submit(EDP_PROFILE)

    sapio.assert_called_once_with(profile_id='p1', study_id='STUDY1')
    assert context['action_feedback'] == SUCCESS
    copo_schema.generate_schema_record.assert_called_once_with(
        profile_id='p1', checklist_id='C1', study_id='STUDY1'
    )
    assert context['component'] == 'schema_records'


def test_a_failed_submission_does_not_redraw_the_table():
    context, _, copo_schema = submit(
        EDP_PROFILE, {'status': 'error', 'message': 'Sapio is down'}
    )

    assert context['action_feedback'] == {'status': 'error', 'message': 'Sapio is down'}
    copo_schema.generate_schema_record.assert_not_called()


def test_other_profile_types_are_not_submitted_to_sapio():
    context, sapio, _ = submit({'_id': 'p1', 'type': 'genomics'})

    sapio.assert_not_called()
    assert context['action_feedback']['status'] == 'error'
