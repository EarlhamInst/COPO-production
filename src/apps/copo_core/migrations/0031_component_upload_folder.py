from django.db import migrations, models

# Folder under `local_uploads/<profile_id>/` that each schema's data files are
# saved to. Production runs `migrate` on startup but not `setup_profile_types`,
# so existing components are filled in here as well as in setup_profile_types.
UPLOAD_FOLDERS = {
    'COPO_READ': 'read',
    'COPO_SINGLE_CELL': 'singlecell',
    'COPO_IMAGE_REMBI': 'images',
    'COPO_IMAGE_STX_FISH': 'images',
    'EI_EDP': 'lims',
}


def set_upload_folders(apps, schema_editor):
    Component = apps.get_model('copo_core', 'Component')
    for schema_name, upload_folder in UPLOAD_FOLDERS.items():
        Component.objects.filter(schema_name=schema_name).update(
            upload_folder=upload_folder
        )


class Migration(migrations.Migration):

    dependencies = [
        ('copo_core', '0030_banner_expires_at'),
    ]

    operations = [
        migrations.AddField(
            model_name='component',
            name='upload_folder',
            field=models.CharField(blank=True, max_length=100, null=True),
        ),
        migrations.RunPython(set_upload_folders, migrations.RunPython.noop),
    ]
