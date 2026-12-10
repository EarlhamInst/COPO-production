# Record actions that the EDP app adds to the shared schema pages
# (see `src/apps/copo_core/record_actions.py`)

from common.dal.profile_da import Profile
from src.apps.copo_schema_submission.utils import copo_single_cell

from . import edp_utils
from .constants import EDP_PROFILE_TYPE


def submit_lims_sapio(broker):
    '''Submits the profile's manifest for the posted study to the Sapio
    project created for the profile'''
    checklist_id = broker.request_dict.get('singlecell_checklist_id', str())
    study_id = broker.request_dict.get('study_id', '')

    profile = Profile().get_record(broker.profile_id) or {}
    if profile.get('type', '').lower() != EDP_PROFILE_TYPE.lower():
        result = {
            'status': 'error',
            'message': 'Profiles of this type are not linked to a LIMS so, nothing was submitted.',
        }
    else:
        result = edp_utils.submit_lims_manifest_to_sapio(
            profile_id=str(profile['_id']), study_id=study_id
        )

    status = result.get('status', 'success')
    broker.context['action_feedback'] = {
        'status': status,
        'message': result.get('message', 'success'),
    }

    # Refresh on both 'success' and 'warning' messages so that
    # the 'Status' and 'Error' columns redraw
    if status in ('success', 'warning'):
        broker.context['table_data'] = copo_single_cell.generate_singlecell_record(
            profile_id=broker.profile_id, checklist_id=checklist_id, study_id=study_id
        )
        broker.context['component'] = 'singlecell'
    return broker.context
