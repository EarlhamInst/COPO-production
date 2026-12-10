from django.urls import path, re_path
from . import views

app_name = 'copo_miappe_schemas'

urlpatterns = [

    re_path(r'parse_miappe_spreadsheet/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/', views.parse_miappe_spreadsheet,
         name="parse_miappe_spreadsheet"),
    re_path(r'save_miappe_records/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/', views.save_miappe_records,
         name="save_miappe_records"),

    re_path(r"download_manifest/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<study_id>[A-Za-z0-9]+)", views.download_manifest),
    re_path(r"download_initial_manifest/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<checklist_id>\w+)", views.download_init_blank_manifest, name="download_initial_manifest"),

    re_path(r'view/(?P<profile_id>[a-z0-9]+)/(?P<schema_name>\w+)/(?P<ui_component>\w+)', views.copo_miappe,
         name='copo_miappe'),

    re_path(r'term/(?P<schema_name>\w+)/(?P<term>\w+)', views.display_term, name='display_term'),
         
]
