from django.contrib.auth.decorators import login_required
from django.shortcuts import render

from common.dal.profile_da import Profile
from common.utils.helpers import get_not_deleted_flag
from src.apps.copo_core.views import web_page_access_checker
from src.apps.copo_schema_submission.utils.da import SchemaRecords


@login_required
@web_page_access_checker
def copo_accessions_schema(request, profile_id, ui_component):
    request.session['profile_id'] = profile_id
    profile = Profile().get_record(profile_id)

    # The profile's studies of every schema
    studies = SchemaRecords.find_records(
        profile_id=profile_id,
        filter_by={"profile_id": profile_id, "deleted": get_not_deleted_flag()},
        projection={
            "study_id": 1,
            "checklist_id": 1,
            "schema_name": 1,
            "_id": 0,
            "components.study": 1,
        },
    )
    for study in studies:
        study["title"] = study["components"]["study"][0].get("title", "")
    return render(
        request,
        'copo/copo_accessions_schema.html',
        {
            'profile_id': profile_id,
            'profile': profile,
            "ui_component": ui_component,
            "studies": studies,
        },
    )
