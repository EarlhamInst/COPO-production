'''Unit tests for the `fix_missing_sample_relationships` management command.

To execute these tests, run: $ pytest test/unit/copo_core/test_fix_missing_sample_relationships.py
'''

from unittest import mock

from src.apps.copo_core.management.commands import (
    fix_missing_sample_relationships as command_module,
)

SAMPLE = {
    '_id': 'sample1',
    'SPECIMEN_ID': 'SPECIMEN1',
    'ORGANISM_PART': 'LEAF',
    'species_list': [{'SYMBIONT': 'TARGET'}],
    'biosampleAccession': 'SAMEA111111111',
}
ALREADY_EXISTS_ERROR = (
    'The object being added already exists in the submission account '
    'with accession: "ERS1234567"'
)


def run(source, ena_records=()):
    with mock.patch.object(command_module, 'Sample') as sample_da, mock.patch.object(
        command_module, 'Source'
    ) as source_da, mock.patch.object(
        command_module, 'cursor_to_list', return_value=[SAMPLE]
    ), mock.patch.object(
        command_module.ena_portal, 'search', return_value=list(ena_records)
    ), mock.patch.object(
        command_module.update_samplefield, 'Command'
    ) as update_samplefield:

        def update_field(field, value, oid):
            source[field] = value

        source_da.return_value.get_by_specimen.return_value = [source]
        source_da.return_value.update_field.side_effect = update_field
        command_module.Command().handle()
    return sample_da.return_value, source_da.return_value, update_samplefield


def test_a_source_with_accessions_is_linked_to_its_sample():
    source = {'_id': 's1', 'biosampleAccession': 'SAMEA2', 'sraAccession': 'ERS2'}

    _, source_da, update_samplefield = run(source)

    source_da.update_field.assert_not_called()
    update_samplefield.return_value.handle.assert_called_once_with(
        samples='SAMEA111111111:sampleDerivedFrom:SAMEA2 '
    )


def test_missing_accessions_are_retrieved_from_ena():
    source = {'_id': 's1', 'error': ALREADY_EXISTS_ERROR}

    sample_da, _, update_samplefield = run(source, [{'accession': 'SAMEA222222222'}])

    assert source['biosampleAccession'] == 'SAMEA222222222'
    assert source['sraAccession'] == 'ERS1234567'
    update_samplefield.return_value.handle.assert_called_once_with(
        samples='SAMEA111111111:sampleDerivedFrom:SAMEA222222222 '
    )
    sample_da.update_field.assert_called_once()


def test_nothing_is_updated_when_ena_has_no_accession():
    source = {'_id': 's1', 'error': ALREADY_EXISTS_ERROR}

    sample_da, source_da, update_samplefield = run(source)

    source_da.update_field.assert_not_called()
    sample_da.update_field.assert_not_called()
    update_samplefield.return_value.handle.assert_not_called()
