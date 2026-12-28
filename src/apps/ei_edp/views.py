from django.contrib.auth.decorators import login_required
from django.http import JsonResponse

from common.dal.profile_da import Profile
from common.utils.logger import Logger
from src.apps.copo_core.views import web_page_access_checker

from .utils import edp_utils
from .utils import linked_samples as linked_samples_utils
from .utils.constants import BATCH_FIELDS, BATCH_ID
from .utils.lims import LIMSUnavailable
from .utils.validation_messages import MESSAGES

l = Logger()


@login_required
def get_sample_batch_options(request):
    # Options for the dialogue that registers a batch of samples under an EDP profile
    try:
        return JsonResponse(edp_utils.get_sample_batch_form_options())
    except LIMSUnavailable as error:
        l.error(str(error))
        return JsonResponse({'status': 'error', 'message': str(error)}, status=503)


@login_required
@web_page_access_checker
def sample_batches(request, profile_id):
    # `GET` lists an EDP profile's sample batches. `POST` adds a batch or if a
    # batch ID is given, changes that batch. Only EDP managers (and data
    # managers) can register samples. The users that the profile is shared with
    # can only upload the samples'and LIMS manifest metadata.
    result = {'status': 'success', 'message': ''}
    if request.method == 'POST':
        if not edp_utils.is_edp_manager(request.user):
            return JsonResponse(
                {
                    'status': 'error',
                    'message': MESSAGES['edp_manager_required_for_samples'],
                },
                status=403,
            )
        fields = {field: request.POST.get(field, '') for field in BATCH_FIELDS}
        batch_id = request.POST.get(BATCH_ID, '')
        if batch_id:
            result = edp_utils.update_sample_batch(profile_id, batch_id, fields)
        else:
            result = edp_utils.add_sample_batch(profile_id, fields)

    try:
        batches = edp_utils.describe_sample_batches(profile_id)
    except Exception as error:
        l.exception(error)
        return JsonResponse(
            {
                'status': 'error',
                'message': MESSAGES['sapio_sample_batch_failure'],
            },
            status=503,
        )
    if batches is None:
        profile = Profile().get_record(profile_id)
        profile_title = profile.get('title', '') if isinstance(profile, dict) else ''
        message = MESSAGES['profile_not_found'].format(
            profile_title=profile_title, profile_id=profile_id
        )
        return JsonResponse({'status': 'error', 'message': message}, status=404)

    return JsonResponse(
        {
            'status': result['status'],
            'message': result.get('message', ''),
            'batches': batches,
        }
    )


@login_required
@web_page_access_checker
def linked_samples(request, profile_id):
    # `GET` lists an EDP profile's batches of existing samples with the
    # BioSamples linked to them and the COPO samples that the user can link.

    # `POST` links BioSamples to a batch (`action=link`), from COPO samples
    # (`sample_ids`) and/or accessions looked up in ENA (`accessions`) or
    # unlinks them (`action=unlink`, `accessions`).
    result = {'status': 'success', 'message': ''}
    if request.method == 'POST':
        batch_id = request.POST.get(BATCH_ID, '')
        accessions = linked_samples_utils.split_accessions(
            request.POST.get('accessions', '')
        )
        if request.POST.get('action') == 'unlink':
            result = linked_samples_utils.unlink_samples(
                profile_id, batch_id, accessions
            )
        else:
            result = linked_samples_utils.link_samples(
                profile_id,
                batch_id,
                request.user.id,
                sample_ids=request.POST.getlist('sample_ids'),
                accessions=accessions,
            )

    try:
        batches = linked_samples_utils.describe_existing_samples_batches(profile_id)
    except Exception as error:
        l.exception(error)
        return JsonResponse(
            {
                'status': 'error',
                'message': MESSAGES['sapio_sample_batch_failure'],
            },
            status=503,
        )
    if batches is None:
        profile = Profile().get_record(profile_id)
        profile_title = profile.get('title', '') if isinstance(profile, dict) else ''
        message = MESSAGES['profile_not_found'].format(
            profile_title=profile_title, profile_id=profile_id
        )
        return JsonResponse({'status': 'error', 'message': message}, status=404)

    response = {
        'status': result['status'],
        'message': result.get('message', ''),
        'batches': batches,
    }
    if request.method == 'GET':
        response['copo_samples'] = linked_samples_utils.list_linkable_copo_samples(
            edp_utils._get_edp_profile(profile_id), request.user.id
        )
    return JsonResponse(response)
