'''MongoDB database collections

`COMPONENT_COLLECTIONS` maps each component name, which is
the `component` that a `DAComponent` subclass passes to
`super().__init__`, to the name of the MongoDB collection
that stores its records.

`handle_dict` holds a handle for each component.

To add a collection, add one entry to `COMPONENT_COLLECTIONS`.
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
    'cgcore': 'CGCoreCollection',
    'datafile': 'DataFileCollection',
    'datafileChecksum': 'DataFileChecksumCollection',
    'ena_read_platform': 'EnaReadPlatformCollection',
    'enaChecklist': 'EnaChecklistCollection',
    'enaFileTransfer': 'EnaFileTransferCollection',
    'group': 'GroupCollection',
    'images': 'ImageCollection',
    'lims': 'LimsCollection',
    'metadata_template': 'MetadataTemplateCollection',
    'person': 'PersonCollection',
    'profile': 'Profiles',
    'publication': 'PublicationCollection',
    'read': 'SampleCollection',  # Read objects are stored on sample records
    'reads_schema': 'ReadCollection',  # Records made from reads manifests (i.e. COPO_READ schema's records)
    'repository': 'RepositoryCollection',
    'sample': 'SampleCollection',
    'schemas': 'SchemasCollection',  # Schemas of every schema-based submission
    'seqannotation': 'SeqAnnotationCollection',
    'singlecell': 'SingleCellCollection',
    'source': 'SourceCollection',
    'stats': 'StatsCollection',
    'submission': 'SubmissionCollection',
    'submissionQueue': 'SubmissionQueueCollection',
    'taggedseq': 'TagSequenceCollection',
    'test': 'TestCollection',
    'textannotation': 'TextAnnotationCollection',
    'validationQueue': 'ValidationQueueCollection',
}

handle_dict = {
    component: get_collection_ref(collection_name)
    for component, collection_name in COMPONENT_COLLECTIONS.items()
}
