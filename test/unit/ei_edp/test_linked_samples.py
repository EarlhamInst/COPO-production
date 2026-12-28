'''Unit tests for batches of samples that are already registered with ENA.

The samples of such a batch are not uploaded and submitted to ENA in COPO.
Instead, their BioSamples are linked to the batch, either from COPO samples
that the user can access (this profile's first) or by accessions that are
looked up in ENA. Each LIMS sample in the batch's LIMS manifest is then from
one of the linked BioSamples, chosen by its name from a dropdown menu.
One BioSample can be chosen for several LIMS samples.

To execute these tests, run: $ pytest test/unit/ei_edp/test_linked_samples.py
'''

from io import BytesIO
from unittest import mock

import pandas as pd
import pytest
import requests
from bson import ObjectId
from openpyxl import Workbook, load_workbook

from src.apps.ei_edp.utils import edp_schema_classes as edp_module
from src.apps.ei_edp.utils import edp_utils, linked_samples
from src.apps.ei_edp.utils.constants import (
    SECTION_ENA,
    SECTION_OTHER_PROFILES,
    SECTION_SHARED_PROFILES,
    SECTION_THIS_PROFILE,
    WORKSHEET_SAMPLE_METADATA,
)
from src.apps.ei_edp.utils.validation_messages import MESSAGES

PROFILE_OID = ObjectId()
PROFILE_ID = str(PROFILE_OID)
OTHER_PROFILE_OID = ObjectId()
USER_ID = 7
# The rule for a submitter sample reference in the EI_EDP schema
REFERENCE_REGEX = '^(?!0)[a-zA-Z0-9]{1,15}$'

LINKED = {
    'biosampleAccession': 'SAMEA1',
    'sample_name': 'leaf1',
    'taxon_id': '4565',
    'scientific_name': 'Triticum aestivum',
    'source': 'ena',
}


def existing_batch(batch_id='b1', no_of_samples=3, linked=()):
    return {
        'batch_id': batch_id,
        'no_of_samples': no_of_samples,
        'sample_type': 'Tissue',
        'container_type': 'Tube',
        'library_type': '',
        'related_pip': 'PIP-1',
        'samples_source': 'existing',
        'lims_sample_record_ids': [],
        'linked_samples': list(linked),
    }


def new_batch(batch_id='b2'):
    return {**existing_batch(batch_id), 'samples_source': 'new', 'linked_samples': []}


def profile_with(*batches):
    return {
        '_id': PROFILE_OID,
        'title': 'This profile',
        'type': 'ei_edp',
        'sapio_project_id': 'PR0001',
        'sample_batches': list(batches),
    }


def ena_response(
    status_code=200, alias='leaf1', taxon_id='4565', name='Triticum aestivum'
):
    response = mock.Mock(status_code=status_code)
    response.text = (
        '<?xml version="1.0" encoding="UTF-8"?><SAMPLE_SET>'
        f'<SAMPLE accession="SAMEA1" alias="{alias}"><SAMPLE_NAME>'
        f'<TAXON_ID>{taxon_id}</TAXON_ID><SCIENTIFIC_NAME>{name}</SCIENTIFIC_NAME>'
        '</SAMPLE_NAME></SAMPLE></SAMPLE_SET>'
    )
    return response


# --- Accessions entered by users ---


def test_accessions_are_split_tidied_up_and_deduplicated():
    assert linked_samples.split_accessions(' samea1, SAMN2;SAMEA1\nSAMD3  ') == [
        'SAMEA1',
        'SAMN2',
        'SAMD3',
    ]


@pytest.mark.parametrize(
    'accession, valid',
    [
        ('SAMEA1234567', True),
        ('SAMN12345678', True),
        ('SAMD00012345', True),
        ('samea1234567', True),
        ('ERS610261', False),
        ('SAMEA', False),
        ('leaf1', False),
    ],
)
def test_biosample_accessions_are_recognised(accession, valid):
    assert linked_samples.is_biosample_accession(accession) is valid


# --- Looking up BioSamples in ENA ---


def test_a_public_biosample_is_looked_up_in_ena():
    with mock.patch.object(linked_samples, '_session') as session:
        session.get.return_value = ena_response()
        biosample = linked_samples.lookup_biosample('samea1')

    assert biosample == {
        'biosampleAccession': 'SAMEA1',
        'sample_name': 'leaf1',
        'taxon_id': '4565',
        'scientific_name': 'Triticum aestivum',
    }
    assert session.get.call_args.args[0].endswith('/xml/SAMEA1')


def test_a_biosample_that_ena_does_not_have_is_not_found():
    # ENA does not have private samples either
    with mock.patch.object(linked_samples, '_session') as session:
        session.get.return_value = mock.Mock(status_code=404)
        with pytest.raises(linked_samples.BiosampleNotFound):
            linked_samples.lookup_biosample('SAMEA1')


def test_ena_being_unreachable_is_told_apart_from_a_missing_biosample():
    with mock.patch.object(linked_samples, '_session') as session:
        session.get.side_effect = requests.ConnectionError('down')
        with pytest.raises(linked_samples.BiosampleLookupFailed):
            linked_samples.lookup_biosample('SAMEA1')


# --- Linking BioSamples to a batch ---


def link(profile, sample_ids=(), accessions=(), copo_samples=(), ena=None):
    with mock.patch(
        'src.apps.ei_edp.utils.edp_utils._get_edp_profile', return_value=profile
    ), mock.patch.object(
        linked_samples, 'get_accessible_profiles', return_value=[profile]
    ), mock.patch.object(
        linked_samples, '_find_copo_samples', return_value=list(copo_samples)
    ), mock.patch.object(
        linked_samples, 'lookup_biosample', side_effect=ena
    ), mock.patch.object(
        linked_samples, 'Profile'
    ) as profile_da:
        result = linked_samples.link_samples(
            PROFILE_ID, 'b1', USER_ID, sample_ids=sample_ids, accessions=accessions
        )
        return result, profile_da.return_value.get_collection_handle.return_value


def saved_linked_samples(collection):
    (query, update), _ = collection.update_one.call_args
    assert query == {'_id': PROFILE_OID, 'sample_batches.batch_id': 'b1'}
    return update['$set']['sample_batches.$.linked_samples']


def test_accessions_are_looked_up_and_linked():
    result, collection = link(
        profile_with(existing_batch()),
        accessions=['SAMEA1'],
        ena=lambda accession: {**LINKED, 'biosampleAccession': accession},
    )

    assert result['status'] == 'success'
    saved = saved_linked_samples(collection)
    assert [s['biosampleAccession'] for s in saved] == ['SAMEA1']
    assert saved[0]['source'] == 'ena'
    assert saved[0]['taxon_id'] == '4565'
    assert 'date_linked' in saved[0]


def test_copo_samples_are_linked_with_where_they_came_from():
    copo_sample = {
        'source_sample_id': 'sample1',
        'source_profile_id': str(OTHER_PROFILE_OID),
        'biosampleAccession': 'SAMEA9',
        'sample_name': 'root9',
        'taxon_id': '3702',
        'scientific_name': 'Arabidopsis thaliana',
        'profile_title': 'Other profile',
    }
    result, collection = link(
        profile_with(existing_batch()),
        sample_ids=['sample1'],
        copo_samples=[copo_sample],
    )

    assert result['status'] == 'success'
    (saved,) = saved_linked_samples(collection)
    assert saved['source'] == 'copo'
    assert saved['source_sample_id'] == 'sample1'
    assert saved['source_profile_id'] == str(OTHER_PROFILE_OID)
    assert saved['biosampleAccession'] == 'SAMEA9'


def test_copo_samples_that_the_user_cannot_access_are_refused():
    # `_find_copo_samples` only finds samples in profiles the user can access
    result, collection = link(profile_with(existing_batch()), sample_ids=['not-mine'])

    assert result == {
        'status': 'error',
        'message': MESSAGES['copo_sample_not_available'],
    }
    collection.update_one.assert_not_called()


def test_nothing_is_linked_if_any_accession_is_invalid_or_not_found():
    def ena(accession):
        if accession == 'SAMEA2':
            raise linked_samples.BiosampleNotFound(accession)
        return {**LINKED, 'biosampleAccession': accession}

    result, collection = link(
        profile_with(existing_batch()), accessions=['SAMEA1', 'SAMEA2', 'ERS1'], ena=ena
    )

    assert result['status'] == 'error'
    assert (
        MESSAGES['biosample_not_found'].format(accession='SAMEA2') in result['message']
    )
    assert (
        MESSAGES['invalid_biosample_accession'].format(accession='ERS1')
        in result['message']
    )
    collection.update_one.assert_not_called()


def test_ena_being_unreachable_is_reported():
    def ena(accession):
        raise linked_samples.BiosampleLookupFailed('down')

    result, collection = link(
        profile_with(existing_batch()), accessions=['SAMEA1'], ena=ena
    )

    assert result == {
        'status': 'error',
        'message': MESSAGES['biosample_lookup_failed'].format(accession='SAMEA1'),
    }
    collection.update_one.assert_not_called()


def test_biosamples_already_linked_are_skipped():
    ena = mock.Mock()
    result, collection = link(
        profile_with(existing_batch(linked=[LINKED])), accessions=['SAMEA1'], ena=ena
    )

    assert result['status'] == 'warning'
    assert result['message'] == MESSAGES['biosample_already_linked'].format(
        accession='SAMEA1'
    )
    ena.assert_not_called()
    collection.update_one.assert_not_called()


def test_a_batch_cannot_have_more_biosamples_than_samples():
    result, collection = link(
        profile_with(existing_batch(no_of_samples=1, linked=[LINKED])),
        accessions=['SAMEA2'],
        ena=lambda accession: {**LINKED, 'biosampleAccession': accession},
    )

    assert result == {
        'status': 'error',
        'message': MESSAGES['too_many_linked_samples'].format(
            no_of_samples=1, linked_sample_count=1, samples_left_to_link=0
        ),
    }
    collection.update_one.assert_not_called()


def test_biosamples_are_only_linked_to_batches_of_existing_samples():
    result, collection = link(
        profile_with({**new_batch(), 'batch_id': 'b1'}), accessions=['SAMEA1']
    )

    assert result == {
        'status': 'error',
        'message': MESSAGES['not_existing_samples_batch'],
    }
    collection.update_one.assert_not_called()


def test_biosamples_cannot_be_unlinked_once_samples_are_submitted_to_the_lims():
    with mock.patch(
        'src.apps.ei_edp.utils.edp_utils._get_edp_profile',
        return_value=profile_with(existing_batch(linked=[LINKED])),
    ), mock.patch(
        'src.apps.ei_edp.utils.edp_utils.get_submitted_batch_sample_counts',
        return_value={'b1': 1},
    ), mock.patch.object(
        linked_samples, 'Profile'
    ) as profile_da:
        result = linked_samples.unlink_samples(PROFILE_ID, 'b1', ['SAMEA1'])

    assert result == {'status': 'error', 'message': MESSAGES['linked_samples_locked']}
    profile_da.return_value.get_collection_handle.return_value.update_one.assert_not_called()


def test_biosamples_are_unlinked():
    other = {**LINKED, 'biosampleAccession': 'SAMEA2'}
    with mock.patch(
        'src.apps.ei_edp.utils.edp_utils._get_edp_profile',
        return_value=profile_with(existing_batch(linked=[LINKED, other])),
    ), mock.patch(
        'src.apps.ei_edp.utils.edp_utils.get_submitted_batch_sample_counts',
        return_value={},
    ), mock.patch.object(
        linked_samples, 'Profile'
    ) as profile_da:
        result = linked_samples.unlink_samples(PROFILE_ID, 'b1', ['samea1'])

    assert result['status'] == 'success'
    assert saved_linked_samples(
        profile_da.return_value.get_collection_handle.return_value
    ) == [other]


# --- Listing the COPO samples that can be linked ---


def test_samples_are_listed_by_this_the_users_other_and_shared_profiles():
    profile = profile_with(existing_batch())
    other_profile = {
        '_id': OTHER_PROFILE_OID,
        'title': 'Another profile',
        'user_id': USER_ID,
    }
    shared_profile = {
        '_id': ObjectId(),
        'title': 'Shared profile',
        'user_id': USER_ID + 1,
    }
    samples = [
        {
            '_id': ObjectId(),
            'profile_id': str(OTHER_PROFILE_OID),
            'name': 'b',
            'biosampleAccession': 'SAMEA2',
            'TAXON_ID': '9606',
            'SCIENTIFIC_NAME': 'Homo sapiens',
        },
        {
            '_id': ObjectId(),
            'profile_id': PROFILE_ID,
            'name': 'a',
            'biosampleAccession': 'SAMEA1',
            'taxon_id': '4565',
            'scientific_name': 'Triticum aestivum',
        },
        {
            '_id': ObjectId(),
            'profile_id': str(shared_profile['_id']),
            'name': 'c',
            'biosampleAccession': 'SAMEA3',
            'taxon_id': '4565',
            'scientific_name': 'Triticum aestivum',
        },
    ]
    with mock.patch.object(
        linked_samples,
        'get_accessible_profiles',
        return_value=[profile, other_profile, shared_profile],
    ), mock.patch.object(linked_samples, 'Sample') as sample_da:
        sample_da.return_value.get_collection_handle.return_value.find.return_value.sort.return_value = (
            samples
        )
        listed = linked_samples.list_linkable_copo_samples(profile, USER_ID)

    assert [s['biosampleAccession'] for s in listed['this_profile']] == ['SAMEA1']
    (other,) = listed['other_profiles']
    # Samples of other profile types name these fields in upper case
    assert (other['taxon_id'], other['scientific_name']) == ('9606', 'Homo sapiens')
    assert other['profile_title'] == 'Another profile'
    # Profiles that other users have shared with the user are listed apart
    (shared,) = listed['shared_profiles']
    assert shared['biosampleAccession'] == 'SAMEA3'
    assert shared['profile_title'] == 'Shared profile'


# --- Batches of existing samples elsewhere ---


def test_linked_biosamples_count_as_submitted_samples_for_the_lims_manifest():
    with mock.patch.object(edp_utils, 'Sample') as sample_da:
        sample_da.return_value.get_collection_handle.return_value.count_documents.return_value = (
            0
        )
        result = edp_utils.check_edp_samples_submitted(
            profile_with(existing_batch(linked=[LINKED]))
        )

    assert result == {'status': 'success', 'message': ''}


def test_lims_manifest_of_a_batch_without_linked_biosamples_is_not_downloaded():
    result = edp_utils.check_lims_blank_manifest(profile_with(existing_batch()), 'b1')

    assert result == {'status': 'warning', 'message': MESSAGES['no_linked_samples']}


def test_no_samples_are_uploaded_for_a_batch_of_existing_samples():
    profile = profile_with(existing_batch())

    assert edp_utils.get_samples_left_to_upload(profile, 'b1') == 0
    assert edp_utils.check_blank_sample_manifest(profile, 'b1') == {
        'status': 'error',
        'message': MESSAGES['existing_samples_batch_no_upload'],
    }


def test_a_batch_with_linked_biosamples_cannot_become_a_batch_of_new_samples():
    profile = profile_with(existing_batch(linked=[LINKED]))
    with mock.patch.object(
        edp_utils, '_get_edp_profile', return_value=profile
    ), mock.patch.object(
        edp_utils, 'get_submitted_batch_sample_counts', return_value={}
    ), mock.patch.object(
        edp_utils, 'count_copo_batch_samples', return_value={}
    ), mock.patch.object(
        edp_utils, '_save_sample_batches'
    ) as save:
        result = edp_utils.update_sample_batch(
            PROFILE_ID,
            'b1',
            {
                'no_of_samples': '3',
                'sample_type': 'Tissue',
                'container_type': 'Tube',
                'related_pip': 'PIP-1',
                'samples_source': 'new',
            },
        )

    assert result == {
        'status': 'error',
        'message': MESSAGES['batch_samples_source_locked'],
    }
    save.assert_not_called()


# --- The BioSamples offered in a LIMS manifest ---


def test_a_batch_of_existing_samples_offers_only_its_linked_biosamples():
    copo_samples = pd.DataFrame(
        [{'biosampleAccession': 'SAMEA9', 'submitter_sample_reference': 'x'}]
    )

    assert edp_module.get_manifest_biosamples(
        existing_batch(linked=[LINKED]), copo_samples
    ) == [
        {
            'biosampleAccession': 'SAMEA1',
            'sample_name': 'leaf1',
            'taxon_id': '4565',
            'scientific_name': 'Triticum aestivum',
        }
    ]


def test_a_batch_of_new_samples_offers_the_profiles_submitted_samples_once_each():
    copo_samples = pd.DataFrame(
        [
            {
                'biosampleAccession': 'SAMEA9',
                'submitter_sample_reference': 'root9',
                'taxon_id': 3702,
                'scientific_name': 'Arabidopsis thaliana',
            },
            {'biosampleAccession': 'SAMEA9', 'submitter_sample_reference': 'root9'},
            {'biosampleAccession': '', 'submitter_sample_reference': 'pending'},
        ]
    )

    assert edp_module.get_manifest_biosamples(new_batch(), copo_samples) == [
        {
            'biosampleAccession': 'SAMEA9',
            'sample_name': 'root9',
            'taxon_id': '3702',
            'scientific_name': 'Arabidopsis thaliana',
        }
    ]


@pytest.mark.parametrize(
    'names, references',
    [
        (['leaf1', 'leaf2'], ['leaf1', 'leaf2']),
        # The names that cannot be used are replaced by the accessions
        (['', 'leaf2'], ['SAMEA1', 'leaf2']),
        (['ena-SAMPLE-TAB-29-01-2026', 'leaf 2'], ['SAMEA1', 'SAMEA2']),
        (['Leaf', 'leaf'], ['SAMEA1', 'SAMEA2']),
        (['SAMEA2', 'leaf2'], ['SAMEA1', 'leaf2']),
        (['SAMEA1', 'leaf2'], ['SAMEA1', 'leaf2']),
    ],
)
def test_samples_are_chosen_by_name_unless_it_is_unusable(names, references):
    biosamples = [
        {'biosampleAccession': f'SAMEA{number}', 'sample_name': name}
        for number, name in enumerate(names, 1)
    ]

    referenced = edp_module.add_submitter_references(biosamples, REFERENCE_REGEX)

    assert [b['submitter_sample_reference'] for b in referenced] == references


def test_linked_samples_are_sectioned_by_whose_profile_they_are_from():
    shared_profile_oid = ObjectId()
    linked = [
        {'biosampleAccession': 'SAMEA1', 'source_profile_id': PROFILE_ID},
        {'biosampleAccession': 'SAMEA2', 'source_profile_id': str(OTHER_PROFILE_OID)},
        {'biosampleAccession': 'SAMEA3', 'source_profile_id': str(shared_profile_oid)},
        {'biosampleAccession': 'SAMEA4'},
    ]
    with mock.patch.object(linked_samples, 'Profile') as profile_da:
        profile_da.return_value.get_collection_handle.return_value.find.return_value = [
            {'_id': OTHER_PROFILE_OID, 'user_id': USER_ID},
            {'_id': shared_profile_oid, 'user_id': 99},
        ]
        sections = linked_samples.get_linked_sample_sections(
            profile_with(), linked, USER_ID
        )

    assert sections == {
        'SAMEA1': SECTION_THIS_PROFILE,
        'SAMEA2': SECTION_OTHER_PROFILES,
        'SAMEA3': SECTION_SHARED_PROFILES,
        'SAMEA4': SECTION_ENA,
    }


def field(term_name, term_access='', term_length='', term_regex=''):
    return {
        'term_name': term_name,
        'term_label': term_name.replace('_', ' ').title(),
        'term_description': '',
        'term_type': 'string',
        'term_access': term_access,
        'term_length': term_length,
        'term_regex': term_regex,
        'version_tissue': 'M',
    }


def write_lims_manifest(profile, lims_samples):
    schema = {
        'name': 'EI_EDP',
        'schemas': {
            'sample': [
                field('sample_id', 'protected'),
                field(
                    'submitter_sample_reference',
                    term_length=15,
                    term_regex=REFERENCE_REGEX,
                ),
                field('taxon_id', 'protected'),
                field('scientific_name', 'protected'),
                field('biosampleAccession', 'protected'),
            ]
        },
        'checklists': {'version_tissue': {}},
        'enums': {},
    }
    template = Workbook()
    template.active.title = 'sample'
    template.create_sheet('How to complete the manifest')
    output = BytesIO()
    request = mock.Mock(GET={'batch_id': 'b1'})
    with mock.patch.object(edp_module, 'Profile') as profile_da, mock.patch.object(
        edp_module, 'get_lims_adapter'
    ) as lims, mock.patch.object(
        edp_module, 'load_workbook', return_value=template
    ), mock.patch.object(
        edp_module, 'requests'
    ) as requests_mock:
        requests_mock.get.return_value.content = b''
        profile_da.return_value.get_record.return_value = profile
        lims.return_value.get_batch_samples.return_value = lims_samples
        lims.return_value.get_project_metadata.return_value = {}
        edp_module.EDPSchemaHandler().write_manifest(
            schema,
            profile_id=PROFILE_ID,
            checklist_id='version_tissue',
            schema_record={'components': {'sample': []}},
            file_path=output,
            request=request,
        )
    output.seek(0)
    return load_workbook(output)


def test_lims_samples_choose_their_reference_from_a_dropdown_menu():
    other_linked = {
        **LINKED,
        'biosampleAccession': 'SAMEA2',
        'sample_name': 'leaf2',
        'source': 'copo',
        'source_profile_id': PROFILE_ID,
    }
    workbook = write_lims_manifest(
        profile_with(existing_batch(linked=[LINKED, other_linked])),
        [
            {'sample_id': 'S1', 'submitter_sample_reference': ''},
            {'sample_id': 'S2', 'submitter_sample_reference': ''},
        ],
    )

    metadata_sheet = workbook[WORKSHEET_SAMPLE_METADATA]
    assert [row[:5] for row in metadata_sheet.values] == [
        (
            'submitter_sample_reference',
            'sample_name',
            'biosampleAccession',
            'taxon_id',
            'scientific_name',
        ),
        (SECTION_THIS_PROFILE, None, None, None, None),
        ('leaf2', 'leaf2', 'SAMEA2', '4565', 'Triticum aestivum'),
        (SECTION_ENA, None, None, None, None),
        ('leaf1', 'leaf1', 'SAMEA1', '4565', 'Triticum aestivum'),
    ]
    # The section headings are bold and cannot be edited
    assert metadata_sheet.protection.sheet is True
    for heading in ('A2', 'A4'):
        assert metadata_sheet[heading].font.bold is True
        assert metadata_sheet[heading].protection.locked is True

    sheet = workbook['sample']
    title_row = 28
    # Column B (submitter sample reference) has the dropdown menu
    (dropdown,) = [
        dv for dv in sheet.data_validations.dataValidation if dv.type == 'list'
    ]
    assert str(dropdown.sqref) == f'B{title_row + 1}:B1000'
    assert dropdown.showErrorMessage is True
    # It lists the samples from a hidden column that leaves out the headings
    assert dropdown.formula1 == f'{WORKSHEET_SAMPLE_METADATA}!$F$2:$F$3'
    assert [cell.value for (cell,) in metadata_sheet['F2:F3']] == ['leaf2', 'leaf1']
    assert metadata_sheet.column_dimensions['F'].hidden is True
    # The worksheet cannot be renamed or deleted
    assert workbook.security.lockStructure is True
    assert workbook.security.workbookPassword
    assert sheet[f'B{title_row + 1}'].protection.locked is False

    # The other sample details are looked up by the reference
    for column, lookup_index in {'C': 4, 'D': 5, 'E': 3}.items():
        cell = sheet[f'{column}{title_row + 1}']
        assert cell.protection.locked is True
        assert f'B{title_row + 1}:B{title_row + 2}' in cell.value.text
        assert (
            f'{WORKSHEET_SAMPLE_METADATA}!$A:$E,{lookup_index},FALSE' in cell.value.text
        )
