from datetime import datetime
from types import SimpleNamespace

from django.conf import settings

from common.schemas.utils.data_utils import join_with_and
from src.apps.copo_core.models import (
    Banner,
    Component,
    ProfileType,
    RecordActionButton,
    TitleButton,
)


def latest_message(request):
    '''
    sm = StatusMessage(message_owner=request.user, message="")
    sm.save()
    '''
    try:
        if request.user.userdetails.active_task:
            status_msgs = request.user.statusmessage_set.latest()
            return {
                "latest_message": status_msgs.message,
                "created": status_msgs.created,
            }
        else:
            return {"latest_message": "No Active Tasks", "created": datetime.utcnow()}
    except:
        return {}


def show_test_environment_banner():
    # On the local, demo and dev instances of COPO, a banner 
    # will be displayed indicating that submissions made 
    # will be deleted after 24 hours
    repositories = join_with_and(settings.REPOSITORY_LABELS.values())
    hours = settings.RECORD_RETENTION_HOURS
    
    if hours is None:
        deleted = 'Data files uploaded to them are deleted after ' + _duration(
            settings.REPOSITORY_UPLOAD_RETENTION_HOURS
        )
        header = 'This is a COPO test instance: submissions go to test services only'
    else:
        deleted = f'Test submissions and data files uploaded to them are deleted after {_duration(hours)}'
        header = (
            f'This is a COPO test instance: submissions are deleted after '
            f'{_duration(hours)}'
        )
    return SimpleNamespace(
        header=header,
        body=(
            f'Submissions can be made to the test services of {repositories}. '
            f'{deleted}.'
            '\n\nUse the production website for real submissions.'
        ),
        # Users can hide this test environment banner until they 
        # close the browser tab but banners from the `Banner` 
        # model cannot be hidden.
        dismissible=True,
    )


def _duration(hours):
    # e.g. '24 hours', '30 days'
    if hours % 24 or hours == 24:
        return f'{hours} hour' + ('s' if hours != 1 else '')
    return f'{hours // 24} days'


def copo_context(request):
    # Get active banners
    banner_objects = Banner.objects.filter(active=True)
    banner = banner_objects[0] if banner_objects else None
    
    # Display a banner reminding users who use the local, demo and dev
    # instances of COPO that test submissions will be deleted.
    # This will only be displayed if no other banner from 
    # the `Banner` model is active
    if not banner and settings.IS_TEST_ENVIRONMENT:
        banner = show_test_environment_banner()

    return {
        "banner": banner,
        "component_def": Component.objects.all(),
        "copo_email": settings.PROJECT_SUPPORT_EMAIL,
        "profile_type_def": ProfileType.objects.all(),
        "title_button_def": TitleButton.objects.all(),
        "record_action_button_def": RecordActionButton.objects.all(),
        "media_url": settings.MEDIA_URL,
        "upload_url": settings.UPLOAD_URL,
        "image_file_extensions": settings.IMAGE_FILE_EXTENSIONS,
        "ena_url_hostname": settings.ENA_URL_HOSTNAME,
        "repository_accession_links": {
            repo: cfg["url_template"]
            for repo, cfg in settings.REPOSITORY_ACCESSION_LINKS.items()
        },
    }
