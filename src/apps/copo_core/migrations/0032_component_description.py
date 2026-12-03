from django.db import migrations, models

# Description shown on each component's page. Production runs `migrate` on
# startup but not `setup_profile_types` so, existing components are filled in
# here as well as in `setup_profile_types`
DESCRIPTIONS = {
    'singlecell': (
        '<p class="m-0">Single-cell sequencing examines the nucleic acid sequence information from individual cells.</p>'
    ),
    'rembi': (
        '<p class="m-0">It is based on Recommended Metadata for Biological Images (REMBI) which provides guidelines '
        'for describing biological images to support <span class="hover-text" '
        'title="Findable, Accessible, Interoperable, Reusable">FAIR</span> data.</p>'
    ),
    'stx_fish': (
        '<p>It is based on Spatial Transcriptomics using Fluorescence In Situ Hybridisation (<span style="font-style: '
        'italic;">STX FISH</span> or <span style="font-style: italic;">ST FISH</span>). This technique maps gene '
        'expression within tissue sections by visualising specific <span class="hover-text" title="Ribonucleic acid">RNA</span> '
        'molecules with fluorescent probes, preserving their spatial context.</p>'
    ),
}


def set_descriptions(apps, schema_editor):
    Component = apps.get_model('copo_core', 'Component')
    for name, description in DESCRIPTIONS.items():
        Component.objects.filter(name=name).update(description=description)


class Migration(migrations.Migration):

    dependencies = [
        ('copo_core', '0031_component_upload_folder'),
    ]

    operations = [
        migrations.AddField(
            model_name='component',
            name='description',
            field=models.TextField(blank=True, null=True),
        ),
        migrations.RunPython(set_descriptions, migrations.RunPython.noop),
    ]
