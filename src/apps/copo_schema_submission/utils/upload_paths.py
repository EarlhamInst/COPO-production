from os.path import join

from django.conf import settings

from src.apps.copo_core.models import Component


class UploadFolderNotSetError(Exception):
    # Raised when a component has not been
    # set up with a name for its upload folder.
    pass


def get_upload_folders():
    # Map each schema name to the name of the
    # upload folder based on the component
    components = (
        Component.objects.exclude(schema_name__isnull=True)
        .exclude(schema_name='')
        .exclude(upload_folder__isnull=True)
        .exclude(upload_folder='')
        .values_list('schema_name', 'upload_folder')
    )
    return dict(components)


def get_upload_folder(schema_name):
    upload_folder_name = get_upload_folders().get(schema_name)
    if not upload_folder_name:
        raise UploadFolderNotSetError(
            f"No upload folder set for the '{schema_name}' schema. "
            'Set `upload_folder` on its `Component` in `setup_profile_types` (for new databases) '
            'and in a data migration (for existing databases; see 0031_component_upload_folder)'
        )
    return upload_folder_name


def get_local_upload_path(profile_id, upload_folder_name, file_name):
    return join(settings.LOCAL_UPLOAD_PATH, profile_id, upload_folder_name, file_name)
