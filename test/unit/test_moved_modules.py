'''Checks that the apps use the modules this refactor moved into common/, so a
copy left behind in an app can't silently drift from the shared one.

To execute these tests, run: $ pytest test/unit/test_moved_modules.py
'''

import importlib

import pytest

from common.dal import assembly_da, schema_da
from common.repositories.ena import annotation_files, assembly_files, samples, webin_cli
from common.repositories.shared import aspera
from common.services import ncbi, ols, tol_name_service

# (module that uses it, name, shared object)
SHARED = [
    ('common.repositories.ena.submission', 'Assembly', assembly_da.Assembly),
    ('common.repositories.ena.submission', 'SchemaRecords', schema_da.SchemaRecords),
    (
        'src.apps.copo_assembly_submission.utils.EnaAssembly',
        'Assembly',
        assembly_da.Assembly,
    ),
    ('src.apps.copo_core.views', 'SchemaRecords', schema_da.SchemaRecords),
    (
        'src.apps.copo_schema_submission.utils.copo_single_cell',
        'Schemas',
        schema_da.Schemas,
    ),
    (
        'common.repositories.ena.submission',
        'get_assembly_file_error',
        assembly_files.get_assembly_file_error,
    ),
    (
        'common.repositories.ena.submission',
        'get_sequence_annotation_file_error',
        annotation_files.get_sequence_annotation_file_error,
    ),
    (
        'common.repositories.ena.submission',
        'run_webin_cli_command',
        webin_cli.run_webin_cli_command,
    ),
    (
        'src.apps.copo_barcoding_submission.utils.EnaTaggedSequence',
        'run_webin_cli_command',
        webin_cli.run_webin_cli_command,
    ),
    (
        'src.apps.copo_assembly_submission.utils.EnaAssembly',
        'run_webin_cli_command',
        webin_cli.run_webin_cli_command,
    ),
    (
        'common.repositories.bioimage.upload',
        'run_aspera_command',
        aspera.run_aspera_command,
    ),
    (
        'common.repositories.ena.validators',
        'get_webin_sample',
        samples.get_webin_sample,
    ),
    (
        'src.apps.copo_schema_submission.utils.validator.SingleCellSchemaValidators',
        'get_public_sample',
        samples.get_public_sample,
    ),
    (
        'common.repositories.ena.synchroniser',
        'fetch_public_records_xml',
        samples.fetch_public_records_xml,
    ),
    (
        'common.repositories.ena.validators',
        'check_ontology_term',
        ols.check_ontology_term,
    ),
    (
        'src.apps.copo_dtol_upload.utils.tol_validators.taxon_validators',
        'entrez_call',
        ncbi.entrez_call,
    ),
    (
        'src.apps.copo_dtol_upload.utils.Dtol_Spreadsheet',
        'query_public_name_service',
        tol_name_service.query_public_name_service,
    ),
]


@pytest.mark.parametrize(
    'module, name, shared', SHARED, ids=[f'{m}.{n}' for m, n, _ in SHARED]
)
def test_the_shared_module_is_used(module, name, shared):
    assert getattr(importlib.import_module(module), name) is shared


@pytest.mark.parametrize(
    'old_module',
    [
        'src.apps.copo_assembly_submission.utils.da',
        'src.apps.copo_schema_submission.utils.da',
        'src.apps.copo_assembly_submission.utils.assembly_utils',
        'src.apps.copo_seq_annotation_submission.utils.seq_annotation_utils',
        'src.apps.copo_dtol_submission.utils.helpers',
        'common.ena_utils',
    ],
)
def test_the_old_module_is_gone(old_module):
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module(old_module)
