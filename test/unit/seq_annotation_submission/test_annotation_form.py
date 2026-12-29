'''Unit tests for the sequence annotation form.

The form has two annotation types:

- 'Sequence annotation' (the existing route) needs a sample, and may have
  runs and experiments.
- 'Decoupled annotation' submits one compressed GFF3 file against an assembly
  that ENA has already given a GCA (Genome assembly) accession. The GCA accession (PRIMARY ID) is
  typed by the user and must be in GCA format (e.g. GCA_xxxxxxxxx.1).

Fields that do not apply to the chosen type are hidden in the browser and
cleared when the form is cleaned, so they are never saved.

To execute these tests, run: $ pytest test/unit/seq_annotation_submission/test_annotation_form.py
'''

import pytest

from src.apps.copo_seq_annotation_submission.forms import (
    AnnotationFilesForm,
    AnnotationForm,
)

GCA_ACCESSION = 'GCA_977927465.1'


def make_form(**data):
    form_data = {
        'study': 'PRJEB101635',
        'title': 'Golden jackal genes',
        'annotation_type': 'decoupled_annotation',
        'description': 'Gene models for mCanAur2',
        'primary_id': GCA_ACCESSION,
    }
    form_data.update(data)
    return AnnotationForm(
        data=form_data,
        sample_accession=['SAMEA120419578'],
        run_accession=['ERR1'],
        experiment_accession=['ERX1'],
    )


# ── PRIMARY ID format ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    'primary_id',
    [
        'GCA_000000001.1',
        'GCA_977927465.12',
        '  GCA_977927465.1  ',  # surrounding whitespace is stripped
    ],
)
def test_primary_id_in_gca_format_is_accepted(primary_id):
    form = make_form(primary_id=primary_id)

    assert form.is_valid(), form.errors
    assert form.cleaned_data['primary_id'] == primary_id.strip()


@pytest.mark.parametrize(
    'primary_id',
    [
        'not an accession',
        'GCA_977927465',  # missing version
        'GCA_97792746.1',  # too few digits
        'GCF_977927465.1',  # RefSeq, not GenBank
        'gca_977927465.1',  # wrong case
        'ERZ123456',  # analysis accession
    ],
)
def test_primary_id_not_in_gca_format_is_rejected(primary_id):
    form = make_form(primary_id=primary_id)

    assert not form.is_valid()
    assert 'GCA format' in form.errors['primary_id'][0]


# ── Required and cleared fields per annotation type ─────────────────────


def test_valid_decoupled_annotation():
    form = make_form()

    assert form.is_valid(), form.errors
    assert form.cleaned_data['primary_id'] == GCA_ACCESSION


@pytest.mark.parametrize('field', ['primary_id', 'description'])
def test_decoupled_annotation_requires_field(field):
    form = make_form(**{field: ''})

    assert not form.is_valid()
    assert field in form.errors


def test_decoupled_annotation_clears_sample_run_and_experiment():
    # Hidden in the browser, but still posted if they had values
    form = make_form(sample='SAMEA120419578', run=['ERR1'], experiment=['ERX1'])

    assert form.is_valid(), form.errors
    assert form.cleaned_data['sample'] == ''
    assert form.cleaned_data['run'] == []
    assert form.cleaned_data['experiment'] == []


def test_sequence_annotation_requires_a_sample():
    form = make_form(annotation_type='sequence_annotation', primary_id='')

    assert not form.is_valid()
    assert 'sample' in form.errors


def test_sequence_annotation_clears_primary_id():
    form = make_form(annotation_type='sequence_annotation', sample='SAMEA120419578')

    assert form.is_valid(), form.errors
    assert form.cleaned_data['primary_id'] == ''


# ── File rows ───────────────────────────────────────────────────────────

ECS_FILES = [
    'genes.gff3.gz',
    'genes.gff3',
    'genes.gff.gz',
    'features.tab.gz',
    'reads.fastq.gz',
]


def file_choices(form, field):
    return [value for value, _ in form.fields[field].choices if value]


def test_decoupled_file_rows_offer_only_compressed_gff3():
    form = AnnotationFilesForm(
        ecs_files=ECS_FILES, annotation_type='decoupled_annotation'
    )

    # ENA's Webin-CLI rejects uncompressed GFF3
    assert file_choices(form, 'file') == ['genes.gff3.gz']
    assert file_choices(form, 'type') == ['gff3']


def test_sequence_annotation_file_rows_offer_its_file_types():
    form = AnnotationFilesForm(
        ecs_files=ECS_FILES, annotation_type='sequence_annotation'
    )

    assert file_choices(form, 'file') == ['genes.gff.gz', 'features.tab.gz']
    assert file_choices(form, 'type') == ['gff', 'tab', 'fasta', 'bed']


def make_file_row(file_name, file_type, annotation_type='sequence_annotation'):
    return AnnotationFilesForm(
        data={'file': file_name, 'type': file_type},
        ecs_files=ECS_FILES,
        annotation_type=annotation_type,
    )


@pytest.mark.parametrize(
    'file_name, file_type, annotation_type',
    [
        ('genes.gff.gz', 'gff', 'sequence_annotation'),
        ('features.tab.gz', 'tab', 'sequence_annotation'),
        ('genes.gff3.gz', 'gff3', 'decoupled_annotation'),
    ],
)
def test_file_row_matching_its_type_is_valid(file_name, file_type, annotation_type):
    form = make_file_row(file_name, file_type, annotation_type)

    assert form.is_valid(), form.errors


@pytest.mark.parametrize(
    'file_name, file_type, expected_extensions',
    [
        ('genes.gff.gz', 'tab', '.tab, .tab.gz'),
        ('features.tab.gz', 'bed', '.bed, .bed.gz'),
        ('genes.gff.gz', 'fasta', '.fasta, .fasta.gz'),
    ],
)
def test_file_row_not_matching_its_type_is_rejected(
    file_name, file_type, expected_extensions
):
    # The file dropdown lists files of every type, so they can be picked mismatched
    form = make_file_row(file_name, file_type)

    assert not form.is_valid()
    assert form.errors['file'] == [
        f"'{file_name}' does not match its file type '{file_type}'. Expected a file ending in {expected_extensions}"
    ]


# -- STUDY (the profile's project) --


def make_study_form(annotation_type, study_accession, sample=''):
    return AnnotationForm(
        data={
            'title': 'Golden jackal genes',
            'annotation_type': annotation_type,
            'description': 'Gene models for mCanAur2',
            'primary_id': GCA_ACCESSION,
            'sample': sample,
        },
        sample_accession=['SAMEA120419578'],
        study_accession=study_accession,
    )


@pytest.mark.parametrize('study_accession', ['', 'PRJEB101635'])
def test_study_is_always_read_only(study_accession):
    attrs = AnnotationForm(study_accession=study_accession)['study'].field.widget.attrs

    assert attrs['readonly'] is True
    # The message is only available if the profile has no project
    assert ('data-no-project-message' in attrs) is not bool(study_accession)


@pytest.mark.parametrize(
    'annotation_type, study_accession, sample, is_valid',
    [
        ('decoupled_annotation', '', '', True),
        ('decoupled_annotation', 'PRJEB101635', '', False),
        ('sequence_annotation', '', 'SAMEA120419578', False),
    ],
)
def test_blank_study_needs_a_decoupled_annotation_and_no_project(
    annotation_type, study_accession, sample, is_valid
):
    form = make_study_form(annotation_type, study_accession, sample)

    assert form.is_valid() is is_valid
    assert ('study' in form.errors) is not is_valid


def test_project_registered_later_is_shown_when_editing():
    form = AnnotationForm(
        study_accession='PRJEB101635',
        seq_annotation={'_id': 'annotation1', 'study': ''},
    )

    assert form['study'].value() == 'PRJEB101635'
