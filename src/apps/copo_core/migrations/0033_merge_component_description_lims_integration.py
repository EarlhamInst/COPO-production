from django.db import migrations

# The `edp` branch and the branches merged into it from `main` each added their
# own migrations after `0030`. This migration joins both so that there is a
# single latest migration, then fills in the description for the EDP LIMS
# integration page's component, which only exists on the `edp` branch.
# NB: Production runs `migrate` on startup but not `setup_profile_types`.
DESCRIPTIONS = {
    'lims_integration': (
        '<p>It incorporates Sapio\'s Laboratory Information Management System '
        '(<span style="font-style: italic;">LIMS</span>) software platform to manage data.</p>'
    ),
}


def set_descriptions(apps, schema_editor):
    Component = apps.get_model('copo_core', 'Component')
    for name, description in DESCRIPTIONS.items():
        Component.objects.filter(name=name).update(description=description)


class Migration(migrations.Migration):

    dependencies = [
        ('copo_core', '0032_component_description'),
        ('copo_core', '0032_profiletype_is_sample_released_on_submission'),
    ]

    operations = [
        migrations.RunPython(set_descriptions, migrations.RunPython.noop),
    ]
