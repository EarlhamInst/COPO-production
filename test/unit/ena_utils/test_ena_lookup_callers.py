'''Unit tests for the code that used to shell out to curl or call ENA directly,
and now uses the shared lookups in common/repositories/ena/:

- check_taxon_ena_submittable (ena.taxonomy.fetch_taxon)
- the reads manifest's save_ena_records view (ena.taxonomy.get_taxa_by_scientific_name)
- the fix_missing_sample_relationships command (ena.portal.search)
- the add_missing_read_run_accessions command (ena.requests.get)
- the ENA record synchroniser (ena.samples.fetch_public_records_xml)

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_lookup_callers.py
'''

import inspect
import json
from unittest import mock

import pytest
import requests
from django.core.management import CommandError

from common.repositories.ena import synchroniser
from common.validators import helpers as validator_helpers
from src.apps.copo_core.management.commands import (
    add_missing_read_run_accessions,
    fix_missing_sample_relationships,
)
from src.apps.copo_read_submission import views as read_views

HUMAN = {
    'taxId': '9606',
    'scientificName': 'Homo sapiens',
    'rank': 'species',
    'submittable': 'true',
    'binomial': 'true',
}


# --- check_taxon_ena_submittable ---


def check_taxon(body=None, error=None, **kwargs):
    with mock.patch.object(
        validator_helpers.ena_taxonomy,
        'fetch_taxon',
        side_effect=error,
        return_value=body,
    ) as fetch, mock.patch.object(validator_helpers, 'logger'):
        errors, taxinfo = validator_helpers.check_taxon_ena_submittable(
            '9606', **kwargs
        )
    return errors, taxinfo, fetch


def test_submittable_species_has_no_errors():
    errors, taxinfo, fetch = check_taxon(json.dumps(HUMAN))

    assert errors == []
    assert taxinfo == HUMAN
    fetch.assert_called_once_with('9606', by='id')


def test_lookup_by_scientific_name_uses_the_first_match():
    errors, taxinfo, fetch = check_taxon(json.dumps([HUMAN]), by='binomial')

    assert errors == []
    assert taxinfo == HUMAN
    assert fetch.call_args.kwargs == {'by': 'binomial'}


@pytest.mark.parametrize('body', ['', 'No results.'])
def test_unknown_taxon_is_reported(body):
    errors, taxinfo, _ = check_taxon(body)

    assert errors == ['ENA returned no results for 9606']
    assert taxinfo is None


@pytest.mark.parametrize(
    'change, expected',
    [
        ({'submittable': 'false'}, 'is not submittable to ENA'),
        ({'rank': 'genus'}, "is not a 'species' or 'subspecies' level entity"),
        ({'binomial': 'false'}, 'is not a valid binomial name'),
    ],
)
def test_taxon_that_cannot_be_submitted_is_reported(change, expected):
    errors, _, _ = check_taxon(json.dumps({**HUMAN, **change}))

    assert len(errors) == 1
    assert expected in errors[0]


def test_non_binomial_taxon_is_accepted_when_not_required():
    errors, _, _ = check_taxon(
        json.dumps({**HUMAN, 'binomial': 'false'}), is_binomial_required=False
    )

    assert errors == []


def test_taxonomy_timeout_asks_the_user_to_retry():
    errors, _, _ = check_taxon(error=requests.exceptions.Timeout('slow'))

    assert 'timed out' in errors[0] and 'please retry' in errors[0]


def test_unreadable_taxonomy_response_is_reported():
    errors, _, _ = check_taxon('<html>Service unavailable</html>')

    assert errors == [
        'ENA returned - <html>Service unavailable</html> - for TAXON_ID 9606'
    ]


def test_unknown_lookup_type_is_refused_without_calling_ena():
    errors, _, fetch = check_taxon(json.dumps(HUMAN), by='common_name')

    assert "is not 'submittable' to ENA" in errors[0]
    fetch.assert_not_called()


# --- save_ena_records (reads manifest) ---


def undecorated(view):
    # The view without its `login_required` and `web_page_access_checker`
    # decorators; the latter doesn't keep `__wrapped__`, so take it from its closure
    view = inspect.unwrap(view)
    return next(
        cell.cell_contents
        for cell in view.__closure__
        if callable(cell.cell_contents)
        and getattr(cell.cell_contents, '__name__', '') == 'save_ena_records'
    )


class StopAfterSample(Exception):
    '''Raised when the view saves the sample, to stop before the data files.'''


@pytest.fixture
def save_reads_manifest():
    saved = {}

    def save_sample(condition, update, **kwargs):
        saved['sample'] = update['$set']
        raise StopAfterSample

    with mock.patch.object(read_views, 'Profile') as profile_da, mock.patch.object(
        read_views, 'ProfileType'
    ), mock.patch.object(read_views, 'EnaChecklist') as checklist_da, mock.patch.object(
        read_views, 'Submission'
    ), mock.patch.object(
        read_views, 'Sample'
    ) as sample_da, mock.patch.object(
        read_views, 'Source'
    ) as source_da, mock.patch.object(
        read_views.ena_taxonomy, 'get_taxa_by_scientific_name'
    ) as get_taxa:
        profile_da.return_value.get_record.return_value = {
            'title': 'Reads',
            'type': 'genomics',
        }
        checklist_da.return_value.get_checklist.return_value = {'fields': {}}
        handle = sample_da.return_value.get_collection_handle.return_value
        handle.find_one.return_value = None
        handle.find_one_and_update.side_effect = save_sample
        source_da.return_value.get_collection_handle.return_value.find_one_and_update.return_value = {
            '_id': 'source1'
        }

        def run(organism):
            request = mock.Mock()
            request.user.id = 1
            request.session = {
                'profile_id': 'p1',
                'checklist_id': 'read',
                'sample_data': [['Sample', 'Organism'], ['s1', organism]],
            }
            view = undecorated(read_views.save_ena_records)
            with pytest.raises(StopAfterSample):
                view(request)
            return saved['sample']

        run.get_taxa = get_taxa
        run.source = source_da.return_value.get_collection_handle.return_value
        yield run


def test_reads_manifest_organism_is_looked_up_without_a_shell(save_reads_manifest):
    save_reads_manifest.get_taxa.return_value = [HUMAN]

    sample = save_reads_manifest('Homo sapiens')

    save_reads_manifest.get_taxa.assert_called_once_with('Homo sapiens')
    assert sample['taxon_id'] == '9606'
    assert sample['derivesFrom'] == 'source1'
    query, update = save_reads_manifest.source.find_one_and_update.call_args.args
    assert (
        query['organism.termAccession']
        == 'http://purl.obolibrary.org/obo/NCBITaxon_9606'
    )
    assert update['$set']['organism']['annotationValue'] == 'Homo sapiens'


def test_reads_manifest_organism_with_shell_characters_is_passed_as_is(
    save_reads_manifest,
):
    # The organism used to be put into a `curl ... shell=True` command
    organism = 'Homo sapiens"; touch /tmp/pwned; echo "'
    save_reads_manifest.get_taxa.return_value = [HUMAN]

    save_reads_manifest(organism)

    save_reads_manifest.get_taxa.assert_called_once_with(organism)


# --- fix_missing_sample_relationships command ---


def retrieve_accession(records=None, error=None):
    with mock.patch.object(
        fix_missing_sample_relationships.ena_portal,
        'search',
        side_effect=error,
        return_value=records,
    ) as search, mock.patch('builtins.print'):
        accession = (
            fix_missing_sample_relationships.Command().retrieve_accession_from_ena(
                'ERS1234567'
            )
        )
    return accession, search


def test_biosample_accession_is_found_with_the_portal_search():
    accession, search = retrieve_accession([{'accession': 'SAMEA123456789'}])

    assert accession == 'SAMEA123456789'
    search.assert_called_once_with(
        'sample', 'secondary_sample_accession=ERS1234567', 'accession'
    )


@pytest.mark.parametrize(
    'records', [[], [{'accession': 'not-a-biosample'}]], ids=['no_records', 'no_match']
)
def test_no_biosample_accession_found(records):
    accession, _ = retrieve_accession(records)

    assert accession is None


@pytest.mark.parametrize(
    'error', [requests.ConnectionError('refused'), ValueError('not json')]
)
def test_portal_search_failure_returns_no_accession(error):
    accession, _ = retrieve_accession(error=error)

    assert accession is None


# --- add_missing_read_run_accessions command ---


@pytest.fixture
def ena_report():
    command = add_missing_read_run_accessions.Command()
    with mock.patch.object(
        add_missing_read_run_accessions.ena_requests, 'get'
    ) as get, mock.patch.object(
        add_missing_read_run_accessions,
        'get_env',
        side_effect=lambda key: {
            'ENA_ENDPOINT_REPORT': 'https://ena.example.org/report/',
            'WEBIN_USER': 'Webin-1@webin.ebi.ac.uk',
            'WEBIN_USER_PASSWORD': 'secret',
        }[key],
    ):
        yield command, get


def run_record(run_id, experiment_id, alias):
    return {'report': {'id': run_id, 'experimentId': experiment_id, 'alias': alias}}


def test_run_accession_is_found_by_experiment_and_alias(ena_report):
    command, get = ena_report
    get.return_value = mock.Mock(
        status_code=200,
        json=mock.Mock(
            return_value=[
                run_record('ERR1', 'ERX1', 'other'),
                run_record('ERR2', 'ERX1', 'run-alias'),
            ]
        ),
    )

    assert command.get_run_accession('ERX1', 'run-alias') == 'ERR2'
    url, user, password = get.call_args.args
    assert url == 'https://ena.example.org/report/runs/ERX1'
    assert (user, password) == ('Webin-1', 'secret')


def test_missing_run_accession_is_a_command_error(ena_report):
    command, get = ena_report
    get.return_value = mock.Mock(status_code=200, json=mock.Mock(return_value=[]))

    with pytest.raises(CommandError, match='No run with alias'):
        command.get_run_accession('ERX1', 'run-alias')


def test_ena_report_error_is_a_command_error(ena_report):
    command, get = ena_report
    get.return_value = mock.Mock(status_code=500, text='down')

    with pytest.raises(CommandError, match='500 down'):
        command.get_run_accession('ERX1', 'run-alias')


def test_password_is_hidden_when_ena_cannot_be_reached(ena_report):
    command, get = ena_report
    get.side_effect = requests.ConnectionError('https://Webin-1:secret@ena refused')

    with pytest.raises(CommandError) as error:
        command.get_run_accession('ERX1', 'run-alias')

    assert 'secret' not in str(error.value)


def test_project_runs_are_fetched_once_and_keyed_by_alias(ena_report):
    command, get = ena_report
    get.return_value = mock.Mock(
        status_code=200, json=mock.Mock(return_value=[run_record('ERR1', 'ERX1', 'a1')])
    )

    with mock.patch.object(
        add_missing_read_run_accessions, 'PROJECT_ACCESSION', 'PRJEB1'
    ):
        assert command.get_project_runs() == {
            'a1': {'id': 'ERR1', 'experimentId': 'ERX1', 'alias': 'a1'}
        }
        command.get_project_runs()

    get.assert_called_once()
    assert get.call_args.kwargs['params']['max-results'] == command.PROJECT_RUNS_LIMIT


# --- ENA record synchroniser ---


SAMPLE_XML = '''<SAMPLE_SET>
  <SAMPLE accession="SAMEA1" alias="a1">
    <SAMPLE_NAME>
      <TAXON_ID>10090</TAXON_ID>
      <SCIENTIFIC_NAME>Mus musculus</SCIENTIFIC_NAME>
    </SAMPLE_NAME>
    <SAMPLE_ATTRIBUTES/>
  </SAMPLE>
</SAMPLE_SET>'''


@pytest.fixture
def synchronise():
    sync = synchroniser.EnaRecordSynchroniser()
    collection_handle = mock.Mock()
    collection_handle.name = 'SampleCollection'
    collection = mock.Mock()
    collection.get_collection_handle.return_value = collection_handle
    record = {
        'accession': 'SAMEA1',
        'record_type': 'sample',
        'collection': collection,
        'data': {
            'TAXON_ID': '9606',
            'SCIENTIFIC_NAME': 'Homo sapiens',
            'biosampleAccession': 'SAMEA1',
        },
    }
    with mock.patch.object(
        synchroniser, 'fetch_public_records_xml'
    ) as fetch, mock.patch.object(synchroniser, 'logger') as logger, mock.patch.object(
        sync, '_build_date_update_dict', return_value={'date_modified': 'now'}
    ):
        sync.fetch, sync.logger, sync.handle, sync.record = (
            fetch,
            logger,
            collection_handle,
            record,
        )
        yield sync


def test_synchroniser_fetches_the_records_and_saves_enas_changes(synchronise):
    synchronise.fetch.return_value = mock.Mock(status_code=200, text=SAMPLE_XML)

    synchronise.apply_ena_record_changes_to_system_records([synchronise.record])

    synchronise.fetch.assert_called_once_with(['SAMEA1'])
    (updates,) = synchronise.handle.bulk_write.call_args.args
    assert len(updates) == 1
    changes = updates[0]._doc['$set']
    assert changes['TAXON_ID'] == '10090'
    assert changes['species_list.0.SCIENTIFIC_NAME'] == 'Mus musculus'
    assert {r['system_field'] for r in synchronise.update_report} == {
        'TAXON_ID',
        'SCIENTIFIC_NAME',
    }


def test_synchroniser_does_nothing_when_ena_returns_an_error(synchronise):
    synchronise.fetch.return_value = mock.Mock(status_code=500, text='down')

    synchronise.apply_ena_record_changes_to_system_records([synchronise.record])

    synchronise.handle.bulk_write.assert_not_called()


def test_synchroniser_logs_when_ena_cannot_be_reached(synchronise):
    synchronise.fetch.side_effect = requests.ConnectionError('refused')

    synchronise.apply_ena_record_changes_to_system_records([synchronise.record])

    synchronise.handle.bulk_write.assert_not_called()
    assert 'refused' in synchronise.logger.exception.call_args.args[0]
