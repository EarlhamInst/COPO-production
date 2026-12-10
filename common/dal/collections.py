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
    # Records made from image manifests (the COPO_IMAGE_* schemas' records)
    'images': 'ImageCollection',
    'metadata_template': 'MetadataTemplateCollection',
    'person': 'PersonCollection',
    'profile': 'Profiles',
    'publication': 'PublicationCollection',
    'read': 'SampleCollection',  # Read objects are stored on sample records
    # Records made from reads manifests (the COPO_READ schema's records). The
    # reads of the older reads component are stored on sample records instead
    'reads_schema': 'ReadCollection',
    'repository': 'RepositoryCollection',
    'sample': 'SampleCollection',
    'seqannotation': 'SeqAnnotationCollection',
    'singlecell': 'SingleCellCollection',
    # Schemas of every schema-based submission e.g. single-cell, not only single-cell's
    'singlecellSchemas': 'SchemasCollection',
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
