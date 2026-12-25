from types import SimpleNamespace

from django.conf import settings

from common.schemas.utils.data_utils import duration, join_with_and
from src.apps.copo_core.models import (
    Banner,
    Component,
    ProfileType,
    RecordActionButton,
    StatusMessage,
    TitleButton,
)


def latest_message(request):
    # The latest data file transfer milestone shown in the
    # notifications popover in the top navigation bar
    if not request.user.is_authenticated:
        return {}
    message = (
        StatusMessage.objects.filter(message_owner=request.user, event__isnull=False)
        .order_by('-created')
        .first()
    )
    if message is None:
        return {'latest_message': 'No file transfers yet', 'created': ''}
    return {
        'latest_message': f'{message.get_event_display()}: {message.message}',
        'created': message.created,
    }


def show_test_environment_banner():
    # On the local, demo and dev instances of COPO, a banner
    # will be displayed indicating that submissions made
    # will be deleted after 1 day
    repositories = join_with_and(list(settings.REPOSITORY_LABELS.values()))
    days = settings.RECORD_RETENTION_DAYS

    if days is None:
        deleted = 'Data files uploaded to them are deleted after ' + duration(
            settings.REPOSITORY_UPLOAD_RETENTION_HOURS
        )
        header = 'This is a COPO test instance: submissions go to test services only'
    else:
        deleted = (
            f'Test submissions are deleted after {duration(days * 24)} and '
            'data files uploaded to them are deleted after '
            f'{duration(settings.REPOSITORY_UPLOAD_RETENTION_HOURS)}'
        )
        header = (
            f'This is a COPO test instance: submissions are deleted after '
            f'{duration(days * 24)}'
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
