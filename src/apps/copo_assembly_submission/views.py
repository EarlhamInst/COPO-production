from django.contrib.auth.decorators import login_required
from django.http import HttpResponse, JsonResponse
from django.shortcuts import render
from rest_framework import status

from common.dal.assembly_da import Assembly
from common.dal.profile_da import Profile
from common.dal.submission_da import Submission
from common.repositories.ena.validation_messages import MESSAGES
from common.s3.s3_connection import S3Connection
from common.utils.notifications import notify_assembly_status
from src.apps.copo_core.views import web_page_access_checker

from .forms import AssemblyForm
from .utils import ena_assembly as assembly_utils


@login_required
def ena_assembly(request, profile_id, assembly_id=None):
    is_error = False
    request.session["profile_id"] = profile_id
    assembly = None

    if assembly_id:
        assembly = Assembly().get_record(assembly_id)
        if not assembly:
            return HttpResponse(
                content="Assembly not exists", status=status.HTTP_400_BAD_REQUEST
            )

    study_accession = ""
    sample_accession = []
    run_accession = []

    existing_sub = Submission().get_all_records_columns(
        filter_by={"profile_id": profile_id, "repository": "ena"}
    )
    existing_accessions = ""
    if existing_sub:
        existing_accessions = existing_sub[0].get("accessions", "")
    if existing_accessions:
        study = existing_accessions.get("project", "")
        if study:
            if isinstance(study, dict):
                study_accession = study.get("accession", "")
            elif isinstance(study, list):
                study_accession = study[0].get("accession", "")
        else:
            study_accession = ""

        samples = existing_accessions.get("sample", "")
        runs = existing_accessions.get("run", "")

        if samples:
            for sample in samples:
                if sample.get("sample_accession", ""):
                    sample_accession.append(sample.get("sample_accession", ""))
        if runs:
            for run in runs:
                if run.get("accession", ""):
                    run_accession.append(run.get("accession", ""))

    ecs_files = []
    s3obj = S3Connection()
    bucket_name = profile_id
    if s3obj.check_for_s3_bucket(bucket_name):
        files = s3obj.list_objects(bucket_name)
        if files:
            for file in files:
                ecs_files.append(file["Key"])

    if request.method == 'POST' or request.method == 'PUT':
        form = AssemblyForm(
            request.POST,
            request.FILES,
            sample_accession=sample_accession,
            assembly=assembly,
            run_accession=run_accession,
            ecs_files=ecs_files,
        )
        if form.is_valid():
            notify_assembly_status(
                data={"profile_id": profile_id},
                msg="Initialising Assembly Submission",
                action="info",
                html_id="assembly_info",
            )
            # this is a dict
            formdata = form.cleaned_data
            # uploading files to folder in COPO
            notify_assembly_status(
                data={"profile_id": profile_id},
                msg="",
                action="show",
                html_id="loading_span",
            )
            # assembly_utils.upload_assembly_files(files)
            assembly_id = request.POST.get("assembly_id", "")

            sub_result = assembly_utils.validate_assembly(
                formdata, profile_id, assembly_id
            )
            if sub_result.get("error", ""):
                errors = sub_result.get("error", "")
                notify_assembly_status(
                    data={"profile_id": profile_id},
                    msg=errors,
                    action="error",
                    html_id="assembly_info",
                )
                is_error = True
                # messages.error(request,sub_result)
            else:
                notify_assembly_status(
                    data={"profile_id": profile_id},
                    msg="The assembly has been created with accession: "
                    + sub_result.get("accession", "Success"),
                    action="info",
                    html_id="assembly_info",
                )

                return JsonResponse(status=200, data=sub_result)
                # form = AssemblyForm(study_accession=study_accession, sample_accession=sample_accession)
            # return HttpResponse()
        else:
            errors = str(form.errors)
            notify_assembly_status(
                data={"profile_id": profile_id},
                msg=errors,
                action="error",
                html_id="assembly_info",
            )
            is_error = True
            # messages.error(request, form.errors)
        # if is_error:
        return JsonResponse(
            status=status.HTTP_400_BAD_REQUEST,
            data={'message': MESSAGES['form_validation_error'], 'errors': errors},
        )

    else:

        # todo I'm probably out of time to do this, but we need to account -maybe?- for a situation in which we have
        # multiple assemblies submitted as part of the same profile, probably the structure in the database need to
        # change slightly so that it is possible for us to link accession and relative sample
        # eg. accessions: {assembly: {accession:,alias:, SAMPLE}} in copo_da add_assembly_accession
        #
        # pass the accessions as "study_accession" and "sample_ccession" to the form so that they are
        # set authomatically and cannot be changed by the user
        form = AssemblyForm(
            study_accession=study_accession,
            sample_accession=sample_accession,
            assembly=assembly,
            run_accession=run_accession,
            ecs_files=ecs_files,
            # initial={"assemblyname": "jdklsad", "coverage": 1, "program": "jiwjd", "platform": "kkfjoep", "mingaplength": 10,
            #         "description": "jfksjkdlfs"}
        )
        return render(
            request,
            "copo/ena_assembly_form.html",
            {"profile_id": profile_id, "form": form, "hide_form": False},
        )


@login_required
@web_page_access_checker
def copo_assembly(request, profile_id, ui_component):
    request.session["profile_id"] = profile_id
    profile = Profile().get_record(profile_id)
    return render(
        request,
        'copo/copo_assembly.html',
        {'profile_id': profile_id, 'profile': profile, "ui_component": ui_component},
    )
