'''MongoDB database collections

- `COMPONENT_COLLECTIONS` maps each component name, which is
  the `component` that a `DAComponent` subclass passes to
  `super().__init__`, to the name of the MongoDB collection
  that stores its records.

- `handle_dict` holds a handle for each component.

- To add a collection, add one entry to `COMPONENT_COLLECTIONS`.

- Collections and their respective date fields listed in
  `TEST_ENVIRONMENT_CLEANUP_COLLECTIONS` are used to determine which
  records should be deleted after non-production (local, demo, dev)
  submissions have passed the retention period.

- Each collection in `COMPONENT_COLLECTIONS` must be in either
  `TEST_ENVIRONMENT_CLEANUP_COLLECTIONS` or
  `COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS`.
'''

from .mongo_util import get_collection_ref

# Collection that stores the UI and database schemas read by `DataSchemas`
SCHEMAS_COLLECTION = 'Schemas'

COMPONENT_COLLECTIONS = {
    'accessions': 'SampleCollection',  # Accessions are stored on sample records
    'annotation': 'AnnotationCollection',
    'apiValidationReport': 'ApiValidationReport',
    'assembly': 'AssemblyCollection',
    'audit': 'AuditCollection',
    'barcode': 'BarcodeCollection',
    'datafile': 'DataFileCollection',
    'datafileChecksum': 'DataFileChecksumCollection',
    'ena_read_platform': 'EnaReadPlatformCollection',
    'enaChecklist': 'EnaChecklistCollection',
    'enaFileTransfer': 'EnaFileTransferCollection',
    'group': 'GroupCollection',
    'images': 'ImageCollection',
    'metadata_template': 'MetadataTemplateCollection',
    'person': 'PersonCollection',
    'phenotyping': 'MiappeCollection',  # Records made from MIAPPE manifests
    'profile': 'Profiles',
    'publication': 'PublicationCollection',
    'read': 'SampleCollection',  # Read objects are stored on sample records
    'reads_schema': 'ReadCollection',  # Records made from reads manifests (i.e. COPO_READ schema's records)
    'repository': 'RepositoryCollection',
    'sample': 'SampleCollection',
    'schemas': 'SchemasCollection',  # Schemas of every schema-based submission
    # Contains both decoupled and sequence annotations
    'seqannotation': 'AnnotationCollection',
    'singlecell': 'SingleCellCollection',
    'source': 'SourceCollection',
    'stats': 'StatsCollection',
    'submission': 'SubmissionCollection',
    'submissionQueue': 'SubmissionQueueCollection',
    # Barcodes are known as tagged sequences in ENA
    'taggedseq': 'BarcodeCollection',
    'test': 'TestCollection',
    'textannotation': 'TextAnnotationCollection',
    'validationQueue': 'ValidationQueueCollection',
}

handle_dict = {
    component: get_collection_ref(collection_name)
    for component, collection_name in COMPONENT_COLLECTIONS.items()
}

'''
Names of MongoDB database collections and their date field in the format -
(collection name, date field, optional profile_id field).

The `profile_id` field means that the collection is linked to its profile. 
It is used since the collection may not not have a date field for some 
of its records.

Records in these collections are deleted after `RECORD_RETENTION_DAYS`.

Local, demo and dev instances of COPO are regarded as test environments.
'''
TEST_ENVIRONMENT_CLEANUP_COLLECTIONS = [
    ('AnnotationCollection', 'date_created'),
    ('AssemblyCollection', 'date_created'),
    ('BarcodeCollection', 'created_date'),
    ('DataFileChecksumCollection', 'date_modified'),
    ('DataFileCollection', 'date_created', 'profile_id'),
    ('EnaFileTransferCollection', 'created'),
    ('ImageCollection', 'date_created'),
    ('MiappeCollection', 'date_created'),
    ('ReadCollection', 'date_created'),
    ('SampleCollection', 'time_created'),
    ('SingleCellCollection', 'date_created'),
    ('SourceCollection', 'date_created'),
    ('SubmissionCollection', 'date_created'),
    ('TestCollection', 'date_created'),
]

# These are collections whose records are never deleted on test environments.
# They pertain to profiles, reference data, logs and queues.
COLLECTIONS_KEPT_ON_TEST_ENVIRONMENTS = {
    'ApiValidationReport',
    'AuditCollection',
    'EnaChecklistCollection',
    'EnaReadPlatformCollection',
    'GroupCollection',
    'MetadataTemplateCollection',
    'PersonCollection',
    'Profiles',
    'PublicationCollection',
    'RepositoryCollection',
    'SchemasCollection',
    'StatsCollection',
    'SubmissionQueueCollection',
    'TextAnnotationCollection',
    'ValidationQueueCollection',
}
