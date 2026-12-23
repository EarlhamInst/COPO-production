import functools
import json

import bson.json_util as json_util
from allauth.socialaccount.models import SocialAccount
from bson import ObjectId
from bson import json_util as j
from bson.errors import InvalidId
from django.contrib.admin.views.decorators import staff_member_required
from django.contrib.auth.decorators import login_required
from django.db.models import Q
from django.http import HttpResponse, HttpResponseBadRequest, JsonResponse
from django.shortcuts import redirect, render
from django.views.decorators.http import require_POST
from jsonpickle import encode
from rest_framework import status

from common.dal.assembly_da import Assembly
from common.dal.copo_base_da import DAComponent
from common.dal.copo_da import CopoGroup, DataFile, MetadataTemplate
from common.dal.mongo_util import cursor_to_list
from common.dal.profile_da import Profile, ProfileInfo
from common.dal.sample_da import Sample
from common.dal.schema_da import SchemaRecords
from common.dal.submission_da import Submission
from common.exceptions.ServiceUnavailableError import ServiceUnavailableError
from common.lookup.lookup import REPO_NAME_LOOKUP
from common.repositories import base as repo_credentials
from common.s3.s3Connection import S3Connection as s3
from common.schema_versions.lookup.dtol_lookups import (
    SAMPLE_MANAGERS_ACCESSIBLE_WEB_PAGES,
)
from common.schemas.utils import data_utils
from common.utils.copo_lookup_service import COPOLookup
from common.utils.helpers import (
    get_current_user,
    get_group_membership_as_string,
)
from common.utils.logger import logger
from src.apps.api.views.general import *
from src.apps.copo_barcoding_submission.utils.da import TaggedSequence
from src.apps.copo_core.models import ProfileType, UserRepositoryCredential
from src.apps.copo_core.profile_type_hooks import get_profile_type_hooks
from src.apps.copo_core.record_actions import get_record_action
from src.apps.copo_seq_annotation_submission.utils.da import SequenceAnnotation

from .broker_da import BrokerDA, BrokerVisuals
from .models import Component, StatusMessage, TourProgress

da_dict = dict(
    profile=Profile,
    submission=Submission,
    seqannotation=SequenceAnnotation,
    assembly=Assembly,
    files=s3,
    taggedseq=TaggedSequence,
    read=Sample,
    singlecell=SchemaRecords,
)
"""
@login_required
def index(request):
    print(get_env("MEDIA_ROOT"))
    banner = Banner.objects.filter(active=True)
    if len(banner) > 0:
        context = {'user': request.user, "banner": banner[0]}
    else:
        context = {'user': request.user}
    groups = get_group_membership_as_string()
    context['groups'] = groups
    return render(request, 'copo/index.html', context)


def login(request):
    context = {
        'login_form': LoginForm(),
    }
    return render(request, 'copo/auth/login.html', context)
"""


def web_page_access_checker(func):
    # Custom decorator to check if the current web page should be
    # viewed/accessed by the current web page viewer
    def verify_view_access(request, *args, **kwargs):
        member_groups = get_group_membership_as_string()
        current_view = request.resolver_match.view_name

        profile_id = kwargs.get('profile_id', '')

        if not profile_id:
            # Check if current web page viewer is a sample manager and current web page is
            # 'accept/reject samples' web page, if 'yes', grant web page access if not, deny access
            if (
                any(x.endswith('sample_managers') for x in member_groups)
                and 'accept_reject' in current_view
            ):
                return func(request, *args, **kwargs)

            profile_id = request.session.get("profile_id", str())

            # Access web page if no profile ID exists in the request or session
            if not profile_id:
                return func(request, *args, **kwargs)

        profile = Profile().get_record(profile_id)

        if not profile or type(profile) == InvalidId:
            if not kwargs.get('profile_id', ''):
                # Stale session profile_id — clear it and proceed
                request.session.pop("profile_id", None)
                return func(request, *args, **kwargs)
            return handler403(request)
        else:
            user_id = Profile().get_record(ObjectId(profile_id))['user_id']

        profile_type = Profile().get_type(profile_id).lower()
        profile_type_def = ProfileType.objects.get(type=profile_type)

        shared_profiles = list(Profile().get_shared_for_user(id_only=True))

        # The ID output from get_user_id() i.e. current_user_id is
        # the same output from 'request.user.id'
        rightful_page_viewerID = User.objects.get(pk=user_id).id
        current_page_viewerID = request.user.id

        if profile_type_def.is_permission_required:
            if not member_groups or (
                not f"{profile_type}_users" in member_groups
                and not 'data_managers' in member_groups
            ):
                # Deny web page access if the current web page viewer is not a member of the group
                # associated with the profile (ID) associated with the current web page
                return handler403(request)

        if not (current_page_viewerID == rightful_page_viewerID):
            if any(str(x['_id']) == profile_id for x in shared_profiles):
                # Grant web page access if the profile (ID) associated with the current web page
                # belongs to a profile that is shared with the current web page viewer
                return func(request, *args, **kwargs)
            elif 'data_managers' in member_groups:
                # Grant web page access if the current web page viewer is a data manager
                # i.e. a COPO developer/team member
                # with permission to view the web page
                # NB: Useful for viewing web pages related to 'Genomics' profiles
                if profile_type:
                    request.session['profile_id'] = profile_id

                return func(request, *args, **kwargs)

            elif f'{profile_type}_sample_managers' in member_groups:
                # Check if current web page viewer is a sample manager
                # with permission to view the web page
                if any(x in current_view for x in SAMPLE_MANAGERS_ACCESSIBLE_WEB_PAGES):
                    request.session['profile_id'] = profile_id
                    return func(request, *args, **kwargs)
                else:
                    return handler403(request)
            else:
                # Deny web page access if the profile (ID) associated with the current web page
                # is not owned/created by the current web page viewer
                return handler403(request)
        else:
            # Grant web page access if the profile (ID) associated with the current web page
            # is owned/created by the current web page viewer
            return func(request, *args, **kwargs)

    return verify_view_access


def test(request):
    return render(request, 'copo/test.html', {})


def error_page(request):
    return render(request, context={}, template_name="copo/error_page.html")


@login_required
def forward_to_info(request):
    message = request.GET['message']
    control = request.GET['control']
    return render(
        request, 'copo/info_page.html', {'message': message, 'control': control}
    )


@login_required
def get_profile_counts(request):
    profile_id = request.session["profile_id"]
    counts = ProfileInfo(profile_id).get_counts()
    return HttpResponse(encode(counts))


@login_required
def view_templates(request, profile_id):
    request.session["profile_id"] = profile_id
    profile = Profile().get_record(profile_id)

    return render(
        request,
        'copo/metadata_templates.html',
        {'profile_id': profile_id, 'profile': profile},
    )


@login_required
def author_template(request, template_id):
    record = MetadataTemplate().get_by_id(template_id)
    context = {"template_name": record["template_name"], "template_id": template_id}
    return render(request, "copo/author_metadata_template.html", context)


@login_required
def copo_repositories(request):
    user = request.user.id
    return render(request, 'copo/my_repositories.html')


@login_required
def resolve_submission_id(request, submission_id):
    sub = Submission().get_record(submission_id)
    # get all file metadata
    output = dict()
    files = list()
    for f in sub.get("bundle", list()):
        file = DataFile().get_record(f)
        files.append(file["description"]["attributes"])
    output["files"] = files
    output["accessions"] = sub["accessions"]
    output["metadata"] = {}
    output["metadata"]["dc"] = sub["meta"]["fields"]
    return HttpResponse(j.dumps(output))


def copo_visualize_accessions(request):
    return _core_visualize(request)


@login_required
def copo_visualize(request):
    return _core_visualize(request)


def _core_visualize(request):
    context = dict()

    task = request.POST.get("task", str())

    profile_id = request.POST.get("profile_id", str())

    if not profile_id:
        profile_id = request.session.get("profile_id", str())

    context["quick_tour_flag"] = request.session.get("quick_tour_flag", True)
    # for displaying tour message across site
    request.session["quick_tour_flag"] = context["quick_tour_flag"]
    component = request.POST.get("component", str())
    subcomponent = request.POST.get("subcomponent", str())

    da_object = DAComponent(
        profile_id=profile_id, component=component, subcomponent=subcomponent
    )
    if component in da_dict:
        da_object = da_dict[component](profile_id=profile_id, subcomponent=subcomponent)

    target_id = request.POST.get("target_id", None)
    if component == "read" and target_id:
        target_id = target_id.split("_")[0]

    broker_visuals = BrokerVisuals(
        context=context,
        profile_id=profile_id,
        request=request,
        user_id=request.user.id,
        component=request.POST.get("component", str()),
        target_id=target_id,
        quick_tour_flag=request.POST.get("quick_tour_flag", False),
        datafile_ids=json.loads(request.POST.get("datafile_ids", "[]")),
        request_dict=request.POST.dict(),
        da_object=da_object,
    )

    task_dict = dict(
        table_data=broker_visuals.do_table_data,
        server_side_table_data=broker_visuals.do_server_side_table_data,
        profiles_counts=broker_visuals.do_profiles_counts,
        # wizard_messages=broker_visuals.do_wizard_messages,  deprecated
        # metadata_ratings=broker_visuals.do_metadata_ratings,
        # description_summary=broker_visuals.do_description_summary,
        # un_describe=broker_visuals.do_un_describe,
        attributes_display=broker_visuals.do_attributes_display,
        help_messages=broker_visuals.get_component_help_messages,
        update_quick_tour_flag=broker_visuals.do_update_quick_tour_flag,
        get_component_info=broker_visuals.do_get_component_info,
        get_profile_info=broker_visuals.do_get_profile_info,
        get_submission_accessions=broker_visuals.do_get_submission_accessions,
        get_submission_datafiles=broker_visuals.do_get_submission_datafiles,
        # get_destination_repo=broker_visuals.do_get_destination_repo,
        # get_repo_stats=broker_visuals.do_get_repo_stats,
        # managed_repositories=broker_visuals.do_managed_repositories,
        # get_submission_meta_repo=broker_visuals.do_get_submission_meta_repo,
        view_submission_remote=broker_visuals.do_view_submission_remote,
    )

    if task in task_dict:
        context = task_dict[task]()

    out = jsonpickle.encode(context, unpicklable=False)
    return HttpResponse(out, content_type='application/json')


@login_required
@web_page_access_checker
def copo_forms(request):
    context = dict()
    task = request.POST.get("task", str())

    profile_id = request.session.get("profile_id", str())

    if request.POST.get("profile_id", str()):
        profile_id = request.POST.get("profile_id")
        request.session["profile_id"] = profile_id

    component = request.POST.get("component", str())
    da_object = DAComponent(profile_id=profile_id, component=component)
    if component in da_dict:
        da_object = da_dict[component](profile_id=profile_id)

    broker_da = BrokerDA(
        context=context,
        profile_id=profile_id,
        component=request.POST.get("component", str()),
        referenced_field=request.POST.get("referenced_field", str()),
        referenced_type=request.POST.get("referenced_type", str()),
        target_id=request.POST.get("target_id", str()),
        target_ids=json.loads(request.POST.get("target_ids", "[]")),
        datafile_ids=json.loads(request.POST.get("datafile_ids", "[]")),
        auto_fields=request.POST.get("auto_fields", dict()),
        visualize=request.POST.get("visualize", str()),
        id_handle=request.POST.get("id_handle", str()),
        user_id=request.user.id,
        action_type=request.POST.get("action_type", str()),
        id_type=request.POST.get("id_type", str()),
        data_source=request.POST.get("data_source", str()),
        user_email=request.POST.get("user_email", str()),
        bundle_name=request.POST.get("bundle_name", str()),
        request_dict=request.POST.dict(),
        da_object=da_object,
    )

    task_dict = dict(
        resources=broker_da.do_form_control_schemas,
        save=broker_da.do_save_edit,
        edit=broker_da.do_save_edit,
        delete=broker_da.do_delete,
        validate_and_delete=broker_da.validate_and_delete,
        form=broker_da.do_form,
        # form_and_component_records=broker_da.do_form_and_component_records,
        # doi=broker_da.do_doi,
        # initiate_submission=broker_da.do_initiate_submission,
        user_email=broker_da.do_user_email,
        component_record=broker_da.do_component_record,
        component_form_record=broker_da.component_form_record,
        # sanitise_submissions=broker_da.do_sanitise_submissions,
        # create_rename_description_bundle=broker_da.create_rename_description_bundle,
        # clone_description_bundle=broker_da.do_clone_description_bundle,
        lift_submission_embargo=broker_da.do_lift_submission_embargo,
        submit_assembly=broker_da.do_submit_assembly,
        submit_annotation=broker_da.do_submit_annotation,
        submit_read=broker_da.do_submit_read,
        submit_sample=broker_da.do_submit_sample,
        delete_read=broker_da.do_delete_read,
        delete_sample=broker_da.do_delete_sample,
        submit_tagged_seq=broker_da.do_submit_tagged_seq,
        delete_singlecell=broker_da.do_delete_singlecell,
        submit_singlecell_ena=broker_da.do_submit_singlecell_ena,
        submit_singlecell_zenodo=broker_da.do_submit_singlecell_zenodo,
        publish_singlecell_ena=broker_da.do_publish_singlecell_ena,
        publish_singlecell_zenodo=broker_da.do_publish_singlecell_zenodo,
        make_snapshot=broker_da.do_make_snapshot,
        check_blank_manifest=broker_da.do_check_blank_manifest,
        check_manifest_upload=broker_da.do_check_manifest_upload,
    )

    # COPO's own actions come first, then those that apps register
    action = task_dict.get(task)
    if action is None and get_record_action(task):
        action = functools.partial(get_record_action(task), broker_da)

    if action:
        try:
            context = action()
        except ServiceUnavailableError as error:
            context = dict()
            context["action_feedback"] = {
                "status": "error",
                "message": f"The form could not be built. {error}",
            }

    out = jsonpickle.encode(context, unpicklable=False)
    status = context.get("action_feedback", dict()).get("status", "success")
    if status == "success" or status == "warning":
        return HttpResponse(status=200, content=out, content_type='application/json')

    return HttpResponse(out, content_type='application/json')


"""
@login_required
def delete_profile(request):
    context = dict()
    task = request.POST.get("task", str())

    x = 0
    profile_ids = []
    while request.POST.get("target_id[" + str(x) + "][record_id]", ""):
        profile_ids.append(request.POST.get("target_id[" + str(x) + "][record_id]", ""))
        x += 1

    response = HttpResponse(content_type="application/json")
    response.status_code = 200
    profiles_undeleted = []
    if not profile_ids:
        response.status_code = 405
    else:
        for profile in profile_ids:
            if not Profile().validate_and_delete(profile):
                profiles_undeleted.append(profile)
                response.status_code = 405
    undeleted_json = json.dumps({"undeleted": profiles_undeleted})
    response.write(undeleted_json)
    return response
"""


@login_required
@staff_member_required
def copo_admin(request):
    context = dict()
    task = request.POST.get("task", str())

    out = jsonpickle.encode(context)
    return HttpResponse(out, content_type='application/json')


@login_required
def copo_submissions(request, profile_id):
    request.session["profile_id"] = profile_id
    profile = Profile().get_record(profile_id)

    return render(
        request,
        'copo/copo_submission.html',
        {'profile_id': profile_id, 'profile': profile},
    )


@login_required
def copo_get_submission_table_data(request):
    profile_id = request.POST.get('profile_id')
    submission = Submission(profile_id=profile_id).get_all_records(
        sort_by="date_created", sort_direction="-1"
    )
    for s in submission:
        s['date_created'] = s['date_created'].strftime('%d %b %Y - %I:%M %p')
        s['date_modified'] = s['date_modified'].strftime('%d %b %Y - %I:%M %p')
        s['display_name'] = REPO_NAME_LOOKUP[s['repository']]
        if s['complete'] == 'false' or s['complete'] == False:
            s['status'] = 'Pending'
        else:
            s['status'] = 'Submitted'

    out = j.dumps(submission)
    return HttpResponse(out)


@login_required
def goto_error(request, message="Something went wrong, but we're not sure what!"):
    try:
        logger.log(message)
    finally:
        context = {'message': message}
        return render(request, 'copo/error_page.html', context)


"""
def copo_logout(request):
    logout(request)
    return render(request, 'copo/auth/logout.html', {})

def copo_register(request):
    if request.method == 'GET':
        return render(request, 'copo/register.html')
    else:
        # create user and return to auth page
        firstname = request.POST['frm_register_firstname']
        lastname = request.POST['frm_register_lastname']
        email = request.POST['frm_register_email']
        username = request.POST['frm_register_username']
        password = request.POST['frm_register_password']

        user = User.objects.create_user(username, email, password)
        user.set_password(password)
        user.last_name = lastname
        user.first_name = firstname
        user.save()

        return render(request, 'copo/templates/account/auth.html')
"""


@login_required
def view_user_info(request):
    user = get_current_user()
    # op = Orcid().get_orcid_profile(user)
    d = SocialAccount.objects.get(user_id=user.id)
    op = json.loads(json.dumps(d.extra_data).replace("-", "_"))
    data_dict = {'orcid': op, "repos": _serialize_repo_credentials(user)}

    return render(request, 'copo/user_info.html', data_dict)


def _serialize_repo_credentials(user):
    """Build the per-repository credential state for the user info page.

    One entry per registered provider: its form fields plus whether this user
    already has stored, validated credentials. Drives the re-enter/re-validate
    control and, on the submit popup, the enter-your-own form.
    """
    repos = []
    for provider in repo_credentials.all_providers():
        row = UserRepositoryCredential.objects.filter(
            user=user, repo_key=provider.key
        ).first()
        repos.append(
            {
                "key": provider.key,
                "label": provider.label,
                "fields": [
                    {
                        "name": f.name,
                        "label": f.label,
                        "secret": f.secret,
                        "help_text": f.help_text,
                    }
                    for f in provider.fields
                ],
                "has_credentials": bool(row and row.payload),
                "is_valid": bool(row and row.is_valid),
                "validated_at": (
                    row.validated_at.isoformat() if row and row.validated_at else None
                ),
            }
        )
    return repos


@login_required
@require_POST
def save_repository_credentials(request):
    """Persist (and validate) a user's own credentials for one repository."""
    user = get_current_user()
    repo_key = request.POST.get("repo_key", "").strip()
    try:
        provider = repo_credentials.get_provider(repo_key)
    except repo_credentials.CredentialResolutionError as e:
        return HttpResponseBadRequest(
            json.dumps({"status": "error", "message": str(e)}),
            content_type="application/json",
        )

    values = {f.name: request.POST.get(f.name, "") for f in provider.fields}
    try:
        ok, message = repo_credentials.save_user_credentials(
            user, repo_key, values, validate=True
        )
    except Exception as e:
        return HttpResponse(
            json.dumps({"status": "error", "is_valid": False, "message": str(e)}),
            content_type="application/json",
        )

    return HttpResponse(
        json.dumps(
            {"status": "success" if ok else "error", "is_valid": ok, "message": message}
        ),
        content_type="application/json",
    )


@login_required
@require_POST
def delete_repository_credentials(request):
    """Delete the current user's stored credentials for a repository."""
    user = get_current_user()
    repo_key = request.POST.get("repo_key", "").strip()
    deleted, _ = UserRepositoryCredential.objects.filter(
        user=user, repo_key=repo_key
    ).delete()
    return HttpResponse(
        json.dumps(
            {
                "status": "success",
                "deleted": bool(deleted),
                "message": (
                    "Stored credentials deleted."
                    if deleted
                    else "No stored credentials to delete."
                ),
            }
        ),
        content_type="application/json",
    )


@login_required
def repository_credential_status(request):
    """Report the current user's credential status + form fields for a repository.

    Returns the provider's fields so a submit-time popup can render the
    enter-your-own form without hardcoding any repository's shape.
    """
    user = get_current_user()
    repo_key = request.GET.get("repo_key", request.POST.get("repo_key", "")).strip()
    try:
        provider = repo_credentials.get_provider(repo_key)
    except repo_credentials.CredentialResolutionError as e:
        return HttpResponseBadRequest(
            json.dumps({"status": "error", "message": str(e)}),
            content_type="application/json",
        )

    row = UserRepositoryCredential.objects.filter(user=user, repo_key=repo_key).first()
    return HttpResponse(
        json.dumps(
            {
                "repo_key": provider.key,
                "label": provider.label,
                "fields": [
                    {
                        "name": f.name,
                        "label": f.label,
                        "secret": f.secret,
                        "help_text": f.help_text,
                    }
                    for f in provider.fields
                ],
                "has_credentials": bool(row and row.payload),
                "is_valid": bool(row and row.is_valid),
            }
        ),
        content_type="application/json",
    )


@login_required
def view_groups(request):
    # g = Group().create_group(description="test description")
    member_groups = get_group_membership_as_string()

    # If current logged in  user is in the 'data_manager' group i.e.
    # if current user is a member of the  COPO development team, return all profiles
    # If not, return only the profiles for the current logged in user
    profiles = (
        Profile().get_profiles(search_filter=str())
        if 'data_managers' in member_groups
        else Profile().get_for_user()
    )
    profile_list = cursor_to_list(profiles)

    # Sort list of profiles by 'title' key
    profile_list = sorted(profile_list, key=lambda x: x['title'])

    # Display 'All COPO Profiles' title if current logged in user is a data manager
    # i.e. if current user is a member of the COPO development team
    # If not, display 'Your Profiles' for the current logged in user
    profile_tab_title = (
        'All COPO Profiles' if 'data_managers' in member_groups else 'Your Profiles'
    )

    group_list = cursor_to_list(CopoGroup().get_by_owner(request.user.id))

    '''
    # Get a list of uppercase manifest types
    manifest_types_lst = list(map(str.upper, get_tol_profile_types()))

    # Separate uppercase profile types by commas
    manifest_types_str = ' or '.join([', '.join(
        manifest_types_lst[:-1]), manifest_types_lst[-1]] if len(manifest_types_lst) > 2 else manifest_types_lst)
    '''
    return render(
        request,
        'copo/copo_group.html',
        {
            'request': request,
            'profile_list': profile_list,
            'profile_tab_title': profile_tab_title,
            'group_list': group_list,
        },
    )


"""
# @login_required
@user_is_staff
def administer_repos(request):
    return render(request, 'copo/copo_repository.html', {'request': request})


@user_is_staff
def copo_repositories_admin(request):
    return render(request, 'copo/copo_repository_admin.html', {'request': request})


def manage_repos(request):
    return render(request, 'copo/copo_repo_management.html', {'request': request})


def manage_repositories(request):
    return render(request, 'copo/copo_repository_manage.html', {'request': request})
"""


def handler404(request, exception):
    return error_page(request)


def handler500(request):
    return error_page(request)


def handler403(request, message="You lack permission to view this resource."):
    if "api" in request.resolver_match.namespaces:
        return HttpResponse(
            json.dumps(
                {
                    "status": "error",
                    "message": "Apologies, you do not have permission to access it",
                }
            ),
            status=403,
            content_type="application/json",
        )

    try:
        logger.log(message)
    finally:
        context = {'message': message}
        return render(request, 'copo/unauthorised_page.html', context)


def get_source_count(self):
    profile_id = data_utils.get_current_request().session['profile_id']
    num_sources = ProfileInfo(profile_id).source_count()
    return HttpResponse(encode({'num_sources': num_sources}))


@login_required
def search_copo_components(request, data_source):
    """
    function does local lookup of items given data_source
    :param request:
    :param data_source:
    :return:
    """

    search_term = request.GET.get("q", str())
    accession = request.GET.get("accession", str())
    profile_id = request.GET.get("profile_id", str())
    referenced_field = request.GET.get("referenced_field", str())

    if request.method == 'POST':
        search_term = request.POST.get("q", str())
        accession = request.POST.get("accession", str())
        profile_id = request.POST.get("profile_id", str())
        referenced_field = request.POST.get("referenced_field", str())

    data = COPOLookup(
        search_term=search_term,
        accession=accession,
        data_source=data_source,
        profile_id=profile_id,
        referenced_field=referenced_field,
    ).broker_component_search()

    return HttpResponse(jsonpickle.encode(data), content_type='application/json')


@login_required
def create_group(request):
    name = request.POST['group_name']
    description = request.POST['description']

    if not name or not description:
        return HttpResponseBadRequest(
            'Error Creating Group - Form fields cannot be empty!'
        )

    uid = CopoGroup().create_shared_group(name=name, description=description)

    if uid:
        return HttpResponse(json.dumps({'id': str(uid), 'name': name}))
    else:
        return HttpResponseBadRequest(
            'Forbidden - Group with the same name already exists!'
        )


@login_required
def edit_group(request):
    group_id = request.POST['group_id']
    name = request.POST['group_name']
    description = request.POST['description']

    if not name or not description:
        return HttpResponseBadRequest(
            'Error Updating Group - Form fields cannot be empty!'
        )

    if name and description:
        document = CopoGroup().edit_group(
            group_id=group_id, name=name, description=description
        )

        if document:
            return HttpResponse(json.dumps({'id': str(group_id), 'name': name}))
        else:
            return HttpResponseBadRequest(
                'Forbidden - Group with the same name already exists!'
            )


@login_required
def delete_group(request):
    id = request.GET.get('group_id', '')
    deleted = CopoGroup().delete_group(group_id=id)
    if deleted:
        return HttpResponse(json.dumps({'deleted': True}))
    else:
        return HttpResponseBadRequest('Error Deleting Group - Try Again')


@login_required
def view_group(request):
    id = request.GET.get('group_id', '')
    group_info = CopoGroup().view_shared_group(group_id=id)
    if group_info:
        return HttpResponse(json_util.dumps({'resp': group_info}))
    else:
        return HttpResponseBadRequest('Error Viewing Group - Try Again')


@login_required
def add_profile_to_group(request):
    group_id = request.GET.get('group_id', '')
    profile_id = request.GET.get('profile_id', '')
    resp = CopoGroup().add_profile(group_id=group_id, profile_id=profile_id)
    if resp:
        return HttpResponse(json.dumps({'resp': 'Added to Group'}))
    else:
        return HttpResponseBadRequest(json.dumps({'resp': 'Server Error - Try again'}))


@login_required
def remove_profile_from_group(request):
    group_id = request.GET.get('group_id', '')
    profile_id = request.GET.get('profile_id', '')
    resp = CopoGroup().remove_profile(group_id=group_id, profile_id=profile_id)
    if resp:
        return HttpResponse(json.dumps({'resp': 'Removed from Group'}))
    else:
        return HttpResponseBadRequest(json.dumps({'resp': 'Server Error - Try again'}))


@login_required
def get_profiles_in_group(request):
    group_id = request.GET.get('group_id', '')
    grp_info = CopoGroup().get_profiles_for_group_info(group_id=group_id)
    return HttpResponse(json_util.dumps({'resp': grp_info}))


@login_required
def get_users_in_group(request):
    group_id = request.GET.get('group_id', '')
    usr_info = CopoGroup().get_users_for_group_info(group_id=group_id)
    return HttpResponse(json_util.dumps({'resp': usr_info}))


@login_required
def get_users(request):
    q = request.GET['q']
    x = list(
        User.objects.filter(
            Q(first_name__istartswith=q)
            | Q(last_name__istartswith=q)
            | Q(username__istartswith=q)
        ).values_list('id', 'first_name', 'last_name', 'email', 'username')
    )
    if not x:
        return HttpResponse()
    return HttpResponse(json.dumps(x))


@login_required
def add_user_to_group(request):
    group_id = request.GET.get('group_id', '')
    user_id = request.GET.get('user_id', '')
    grp_info = CopoGroup().add_user_to_group(group_id=group_id, user_id=user_id)
    result = {
        'matched_count': grp_info.matched_count,
        'modified_count': grp_info.modified_count,
        'upserted_id': str(grp_info.upserted_id) if grp_info.upserted_id else None,
    }
    return JsonResponse({'resp': result})


@login_required
def remove_user_from_group(request):
    group_id = request.GET.get('group_id', '')
    user_id = request.GET.get('user_id', '')
    grp_info = CopoGroup().remove_user_from_group(group_id=group_id, user_id=user_id)
    result = {
        'matched_count': grp_info.matched_count,
        'modified_count': grp_info.modified_count,
        'upserted_id': str(grp_info.upserted_id) if grp_info.upserted_id else None,
    }
    return JsonResponse({'resp': result})


@login_required
def join_shared_profile(request, profile_id, token):
    profile = Profile().get_record(profile_id)

    if not profile or isinstance(profile, InvalidId):
        return HttpResponseBadRequest(
            'The profile associated with this link could not be found. '
            'Please contact the person who provided the link '
            'to request a new one.'
        )
    # Only some profile types can be joined from a shared link
    result = get_profile_type_hooks(profile.get('type')).join_shared_profile(
        profile, token
    )
    if result['status'] == 'success':
        return redirect("copo_profile_index:index", permanent=True)
    return HttpResponseBadRequest(result['message'])


def get_tour_progress(request, component):
    if not Component.objects.filter(name=component).exists():
        return JsonResponse(
            {'error': f'Invalid component: {component}'},
            status=status.HTTP_400_BAD_REQUEST,
        )

    completed_stages = []

    if request.user.is_authenticated:
        # Authenticated users use database
        completed_stages = list(
            TourProgress.objects.filter(
                user=request.user, component=component
            ).values_list('stage', flat=True)
        )
    else:
        # Anonymous users use session only
        completed_stages = request.session.get('completed_tours', {}).get(component, [])

    queued_stage = request.session.get('queued_tours', {}).get(component)
    return JsonResponse(
        {'completedStages': completed_stages, 'queuedStage': queued_stage}
    )


@require_POST
def queue_tour_stage(request, component, stage):
    '''
    Queue a tour stage for a given component.
    It is stored server-side so that on next page load,
    the watchComponentForTour JS function can detect it.
    '''
    if not Component.objects.filter(name=component).exists():
        return JsonResponse(
            {'error': f'Invalid component: {component}'},
            status=status.HTTP_400_BAD_REQUEST,
        )

    # Store the queued stage using session
    queued = request.session.setdefault('queued_tours', {})
    if component not in queued:
        queued[component] = []

    if stage not in queued[component]:
        queued[component].append(stage)

    request.session.modified = True
    return JsonResponse({'status': 'queued', 'component': component, 'stage': stage})


@require_POST
def mark_tour_complete(request, component, stage):
    if not Component.objects.filter(name=component).exists():
        return JsonResponse(
            {'error': f'Invalid component: {component}'},
            status=status.HTTP_400_BAD_REQUEST,
        )

    if request.user.is_authenticated:
        # Authenticated users use database
        TourProgress.objects.update_or_create(
            user=request.user,
            component=component,
            stage=stage,
            defaults={'completed': True},
        )
    else:
        # Anonymous users use session only
        completed = request.session.get('completed_tours', {})
        component_stages = completed.get(component, [])

        # Add stage if not already present
        if stage not in component_stages:
            component_stages.append(stage)

        completed[component] = component_stages
        request.session['completed_tours'] = completed
        request.session.modified = True

    # Remove component from queued tours in session if present
    queued = request.session.get('queued_tours', {})
    if component in queued:
        stages = queued[component]

        if isinstance(stages, str):
            stages = [stages]

        if stage in stages:
            stages.remove(stage)

        # If no more stages exist for this component,
        # remove the component key
        if not stages:
            queued.pop(component)

    request.session['queued_tours'] = queued
    request.session.modified = True

    return JsonResponse({'status': 'ok'})


@login_required
@require_POST
def reset_tour_progress(request):
    # Reset all tour progress for the logged-in user
    deleted_count, _ = TourProgress.objects.filter(user=request.user).delete()
    if 'queued_tours' in request.session:
        request.session['queued_tours'] = {}
        request.session.modified = True
    return JsonResponse(
        {'status': 'success', 'message': f'Cleared {deleted_count} tour records.'}
    )


@login_required
@web_page_access_checker
def get_transfer_milestones(request, profile_id):
    # The latest data file transfer milestones of a 
    # profile are displayed with the oldest shown first
    milestones = StatusMessage.objects.filter(
        profile_id=profile_id, event__isnull=False
    ).order_by('-created')[:50]
    return JsonResponse(
        {
            'milestones': [
                {
                    'label': m.get_event_display(),
                    'message': m.message,
                    'created': m.created.isoformat(),
                }
                for m in reversed(milestones)
            ]
        }
    )
