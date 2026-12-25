from django.urls import path, re_path

from . import views

app_name = 'copo_schema'

urlpatterns = [
    re_path(
        r'parse_schema_spreadsheet/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/',
        views.parse_schema_spreadsheet,
        name="parse_schema_spreadsheet",
    ),
    re_path(
        r'save_schema_records/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/',
        views.save_schema_records,
        name="save_schema_records",
    ),
    re_path(
        r"download_manifest/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<study_id>[A-Za-z0-9]+)",
        views.download_manifest,
    ),
    re_path(
        r"download_initial_manifest/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<checklist_id>\w+)",
        views.download_init_blank_manifest,
        name="download_initial_manifest",
    ),
    re_path(
        r'view/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<ui_component>\w+)',
        views.copo_schema,
        name='copo_schema',
    ),
    re_path(
        r'term/(?P<schema_name>\w+)/(?P<term>\w+)',
        views.display_term,
        name='display_term',
    ),
    # A schema-based component's page 
    # e.g. '/copo/schemas/images_rembi/<profile_id>/'.
    # Last so that the routes above are matched first
    re_path(
        r'^(?P<ui_component>\w+)/(?P<profile_id>[a-z0-9]+)/$',
        views.copo_schema_component,
        name='copo_schema_component',
    ),
]
