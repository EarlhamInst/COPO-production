# `0018_profiletype_post_delete_action` is the same migration as on the `edp`
# branch so that the field is added only once when the branches are merged.

from django.db import migrations


class Migration(migrations.Migration):

    dependencies = [
        ('copo_core', '0018_profiletype_post_delete_action'),
        ('copo_core', '0032_component_description'),
    ]

    operations = []
