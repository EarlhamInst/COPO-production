from django.urls import path

from . import consumers

# as_asgi() is added to fix the TypeError: __call__() missing 1 required positional argument: 'send'

websocket_urlpatterns = [
    path('ws/sample_status/<str:profile_id>', consumers.SampleConsumer.as_asgi()),
    path('ws/dtol_status', consumers.DtolConsumer.as_asgi()),
    path('ws/s3_status/<str:uid>', consumers.S3Consumer.as_asgi()),
    path('ws/assembly_status/<str:profile_id>', consumers.AssemblyConsumer.as_asgi()),
    path(
        'ws/annotation_status/<str:profile_id>', consumers.AnnotationConsumer.as_asgi()
    ),
    path('ws/read_status/<str:uid>', consumers.ReadConsumer.as_asgi()),
    path('ws/tagged_seq_status/<str:uid>', consumers.TaggedSeqConsumer.as_asgi()),
    path(
        'ws/schema_records_status/<str:uid>', consumers.SchemaRecordsConsumer.as_asgi()
    ),
    path('ws/submission_status/<str:uid>', consumers.SubmissionConsumer.as_asgi()),
]
