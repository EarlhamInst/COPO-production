'''
Test the ERGA submission workflows such as the sample manifest submission, 
sample manager approval of submitted samples then the reads, assemblies, 
barcodes and sequence annotations submissions (which require samples to 
be submitted first).

Each test adds its samples so, any of them can be run independently. Tests
marked as `external` will submit to ENA's test service.

Apart from the sample manifest type used and the permit files,
this test case applies to ASG and DTOL submission workflows as well.
They were excluded to avoid duplication of individual tests.

To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_erga_project_submissions.py
Add `--headed` to run them live i.e. see the tests live.
Add `-e` to include the tests marked `external`.
'''

import gzip
import hashlib
import random
import time

import pytest
from playwright.sync_api import Page, expect

from test.playwright.e2e.utils.helpers import dismiss_tour_if_present
from test.playwright.e2e.utils.tol_helpers import (
    PERMIT_FILE_NAME,
    ErgaManifest,
    ErgaProfile,
    write_checklist_manifest,
)

# A manifest is validated in the background by Celery (process_tol_validations
# runs every 3 seconds), which also looks its taxa up on ENA and NCBI. Those
# lookups are usually quick but can take minutes when either service is slow
VALIDATION_TIMEOUT = 300000
ENA_TIMEOUT = 1200  # seconds

# -- Test ERGA sample manifest submission journey --


@pytest.fixture
def new_erga_profile(request):
    # Not created yet so that a test can choose whose approval it needs
    profile = ErgaProfile(f'Playwright ERGA {request.node.originalname}')
    profile.delete()
    yield profile
    profile.delete()


@pytest.fixture
def erga_profile(new_erga_profile):
    return new_erga_profile.create()


@pytest.fixture
def manifest(tmp_path):
    return ErgaManifest(tmp_path)


def upload_erga_manifest(page, profile, manifest_path):
    page.goto(f'/copo/copo_sample/view/{profile.id}/sample')
    page.wait_for_load_state('networkidle')
    dismiss_tour_if_present(page)
    page.click('.new-samples-spreadsheet-template')
    # ERGA members have to agree to the code of conduct before each upload
    page.click('#code_okay')
    expect(page.locator('#code_okay')).to_have_count(0)
    page.locator('#sample_spreadsheet_modal #file').set_input_files(manifest_path)


def expect_samples_in_preview(page, manifest):
    preview = page.locator('#sample_parse_table tbody tr')
    expect(preview).to_have_count(
        len(manifest.specimen_ids), timeout=VALIDATION_TIMEOUT
    )
    for specimen_id in manifest.specimen_ids:
        expect(preview.filter(has_text=specimen_id)).to_have_count(1)


def test_valid_manifest_can_be_submitted(
    page: Page, ena_dev_sandbox, erga_profile, manifest
):
    upload_erga_manifest(page, erga_profile, manifest.write())

    expect_samples_in_preview(page, manifest)
    expect(page.locator('#finish_button')).to_be_visible()
    expect(page.locator('#confirm_button')).to_be_hidden()

    # Samples aren't saved until the user confirms. Confirming is covered by
    # test_new_manifest_creates_samples as it calls the ToLID service.
    page.click('#finish_button')
    expect(page.locator('#confirmBtnID')).to_be_visible()
    page.click('#cancelBtnID')
    assert erga_profile.get_samples() == []


def test_invalid_manifest_is_rejected(
    page: Page, ena_dev_sandbox, erga_profile, manifest
):
    path = manifest.write(SPECIMEN_ID='WRONG_PREFIX_1')
    upload_erga_manifest(page, erga_profile, path)

    errors = page.locator('#sample_info.sample-alert-error')
    expect(errors).to_contain_text('WRONG_PREFIX_1', timeout=VALIDATION_TIMEOUT)
    expect(page.locator('#finish_button')).to_be_hidden()


def test_permits_must_match_the_file_names_in_the_manifest(
    page: Page, ena_dev_sandbox, erga_profile, manifest, tmp_path
):
    upload_erga_manifest(page, erga_profile, manifest.write_with_permits())
    expect_samples_in_preview(page, manifest)

    # The samples can't be submitted before their permits are uploaded
    expect(page.locator('#finish_button')).to_be_hidden()
    expect(page.locator('#permits')).to_be_enabled()

    for file_name in ('wrong_name.pdf', PERMIT_FILE_NAME):
        (tmp_path / file_name).write_bytes(b'%PDF-1.4\n%%EOF\n')
    permits = page.locator('#permits_table tbody tr')

    page.set_input_files('#permits', tmp_path / 'wrong_name.pdf')
    expect(page.locator('#sample_info')).to_contain_text(
        'Sample permit files upload problem'
    )
    expect(
        permits.filter(has_text='No Sampling Permits found').filter(
            has_text=PERMIT_FILE_NAME
        )
    ).to_have_count(len(manifest.specimen_ids))
    expect(page.locator('#finish_button')).to_be_hidden()

    page.set_input_files('#permits', tmp_path / PERMIT_FILE_NAME)
    for specimen_id in manifest.specimen_ids:
        expect(permits.filter(has_text=specimen_id)).to_contain_text(
            ['Sampling Permit' + PERMIT_FILE_NAME]
        )
    expect(page.locator('#finish_button')).to_be_visible()


def test_updated_manifest_updates_the_samples(
    page: Page, ena_dev_sandbox, erga_profile, manifest
):
    erga_profile.add_samples(manifest.write())
    assert {s['DATE_OF_COLLECTION'][:10] for s in erga_profile.get_samples()} == {
        '2023-08-22'
    }

    upload_erga_manifest(page, erga_profile, manifest.write_updated())
    expect_samples_in_preview(page, manifest)
    # COPO recognises the samples so, it offers to update them
    expect(page.locator('#finish_button')).to_be_hidden()
    page.click('#confirm_button')
    page.click('#updateBtnID')
    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Samples have been updated successfully', timeout=60000
    )

    samples = erga_profile.get_samples()
    assert [s['SPECIMEN_ID'] for s in samples] == manifest.specimen_ids
    assert {s['DATE_OF_COLLECTION'][:10] for s in samples} == {'2023-08-31'}


@pytest.mark.external
def test_new_manifest_creates_samples(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest
):
    upload_erga_manifest(page, erga_profile, manifest.write())
    expect_samples_in_preview(page, manifest)

    page.click('#finish_button')
    page.click('#confirmBtnID')
    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Samples have been created successfully', timeout=60000
    )

    samples = erga_profile.get_samples()
    assert [s['SPECIMEN_ID'] for s in samples] == manifest.specimen_ids
    assert {s['status'] for s in samples} == {'pending'}


# -- Test ERGA sample images --


def test_sample_images_can_be_viewed(page: Page, erga_profile, manifest):
    erga_profile.add_samples(manifest.write())
    specimen_id = manifest.specimen_ids[0]
    file_name = erga_profile.add_sample_image(specimen_id)

    page.goto(f'/copo/copo_sample/view/{erga_profile.id}/sample')
    page.wait_for_load_state('networkidle')
    dismiss_tour_if_present(page)
    page.locator('#sample_table tbody tr', has_text=specimen_id).click()
    page.click('.copo-dt[data-action="view-images"]')

    image = page.locator('#imageModal img')
    expect(image).to_have_count(1)
    expect(image).to_have_attribute('src', f'/media/sample_images/{file_name}')
    # The width is 0 if the browser couldn't load the image
    expect(image).to_have_js_property('naturalWidth', 1)


# -- Test ERGA sample manifest approval workflow --


def open_pending_samples(page, profile):
    page.goto('/copo/dtol_submission/accept_reject_sample/')
    page.wait_for_load_state('networkidle')
    if page.locator('#group_id').input_value() != 'erga':
        page.select_option('#group_id', 'erga')
        page.wait_for_load_state('networkidle')
    page.locator(f'#profile_titles tr[id="{profile.id}"]').click()


def sample_rows(page, manifest):
    # The specimen IDs only differ in their last character
    specimen_prefix = manifest.specimen_ids[0][:-1]
    rows = page.locator('#profile_samples tbody tr.sample_table_row')
    return rows.filter(has_text=specimen_prefix)


def select_all_samples(page, manifest):
    count = len(manifest.specimen_ids)
    expect(sample_rows(page, manifest)).to_have_count(count, timeout=30000)
    # Clicking a profile reloads its samples more than once and each reload
    # clears the selection. `networkidle` can be reached between two reloads
    # when the server is slow so, select them again if a reload cleared them.
    page.wait_for_load_state('networkidle')
    checked = sample_rows(page, manifest).locator('.form-check-input:checked')
    for _ in range(3):
        page.click('.select-all')
        try:
            expect(checked).to_have_count(count, timeout=5000)
            return
        except AssertionError:
            page.wait_for_load_state('networkidle')
    expect(checked).to_have_count(count)


def test_rejected_samples_move_to_the_rejected_tab(page: Page, erga_profile, manifest):
    erga_profile.add_samples(manifest.write())

    open_pending_samples(page, erga_profile)
    select_all_samples(page, manifest)
    with page.expect_response('**/mark_sample_rejected*'):
        page.click('#accept_reject_button .negative')
    expect(sample_rows(page, manifest)).to_have_count(0)

    page.click('#sample_filter a[href="rejected"]')
    expect(sample_rows(page, manifest)).to_have_count(len(manifest.specimen_ids))
    samples = erga_profile.get_samples()
    assert {s['status'] for s in samples} == {'rejected'}
    assert {s['error'] for s in samples} == {'Sample rejected by curator.'}


def test_samples_stay_pending_until_every_associated_type_approves(
    page: Page, new_erga_profile, manifest
):
    new_erga_profile.create(needs_other_approval=True).add_samples(manifest.write())

    open_pending_samples(page, new_erga_profile)
    select_all_samples(page, manifest)
    page.click('#accept_reject_button .positive')
    with page.expect_response('**/add_sample_to_dtol_submission/'):
        page.click('#code_okay')

    samples = new_erga_profile.get_samples()
    assert len(samples) == len(manifest.specimen_ids)
    for sample in samples:
        assert sample['status'] == 'pending'
        assert sample['approval'] == [new_erga_profile.approver_type]


def poll_ena(get_records, is_done):
    # Celery submits the records and then polls ENA for their accessions
    deadline = time.time() + ENA_TIMEOUT
    while time.time() < deadline:
        records = get_records()
        failed = [r for r in records if r.get('status') == 'rejected' or r.get('error')]
        assert not failed, f'Submission to ENA failed: {failed}'
        if records and all(is_done(record) for record in records):
            return records
        time.sleep(10)
    raise AssertionError(f'Timed out waiting for ENA: {records}')


def submit_samples_to_ena(page, profile, manifest):
    profile.add_samples(manifest.write())
    open_pending_samples(page, profile)
    select_all_samples(page, manifest)
    page.click('#accept_reject_button .positive')
    with page.expect_response('**/add_sample_to_dtol_submission/'):
        page.click('#code_okay')
    return poll_ena(
        profile.get_samples,
        lambda s: s['status'] == 'accepted' and s['biosampleAccession'],
    )


@pytest.mark.external
def test_approved_samples_are_submitted_to_ena(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest
):
    samples = submit_samples_to_ena(page, erga_profile, manifest)
    assert len(samples) == len(manifest.specimen_ids)


# -- Test ERGA reads submission workflow --


@pytest.fixture
def accepted_samples(erga_profile, manifest):
    # Samples with made-up accessions, for everything up to the submission
    erga_profile.add_samples(manifest.write())
    erga_profile.accept_samples()
    return erga_profile.get_samples()


def open_component(page, profile, app, component):
    page.goto(f'/copo/{app}/view/{profile.id}/{component}')
    page.wait_for_load_state('networkidle')
    dismiss_tour_if_present(page)


def choose_manifest(page, checklist_id, path):
    # The dialog's content is loaded after it opens
    dialog = page.locator('.spreadsheet-modal')
    expect(dialog.locator('.checklist')).to_contain_text(checklist_id)
    with page.expect_file_chooser() as chooser:
        dialog.locator('.modal-footer button[id^="upload_"]').click()
    chooser.value.set_files(path)


def make_fastq_files():
    return {
        f'playwright_r{read}.fastq.gz': gzip.compress(
            ''.join(
                f'@read{n}/{read}\n{"ACGT" * 25}\n+\n{"I" * 100}\n' for n in range(50)
            ).encode()
        )
        for read in (1, 2)
    }


def write_reads_manifest(directory, sample, files, **changes):
    row = {
        'Instrument model': 'Illumina NovaSeq 6000',
        'Library name': 'playwright_library',
        'Library source': 'GENOMIC',
        'Library selection': 'RANDOM',
        'Library strategy': 'WGS',
        'Library layout': 'PAIRED',
        'File name': ','.join(files),
        'File checksum': ','.join(hashlib.md5(f).hexdigest() for f in files.values()),
        'biosampleAccession': sample['biosampleAccession'],
        'SPECIMEN_ID': sample['SPECIMEN_ID'],
        'TAXON_ID': sample['TAXON_ID'],
        **changes,
    }
    return write_checklist_manifest(directory / 'reads.xlsx', 'read', [row])


def upload_reads_manifest(page, profile, path):
    open_component(page, profile, 'copo_read', 'read')
    page.click('.new-reads-spreadsheet-template')
    choose_manifest(page, 'read', path)


def test_valid_reads_manifest_can_be_submitted(
    page: Page, erga_profile, accepted_samples, tmp_path
):
    files = make_fastq_files()
    erga_profile.upload_data_files(files)
    path = write_reads_manifest(tmp_path, accepted_samples[0], files)
    upload_reads_manifest(page, erga_profile, path)

    preview = page.locator('#sample_parse_table tbody tr')
    expect(preview).to_have_count(1)
    expect(preview).to_contain_text(accepted_samples[0]['biosampleAccession'])
    expect(page.locator('#save_read_button')).to_be_enabled()

    # Finishing also uploads the files to ENA so, that is covered by
    # test_reads_are_submitted_to_ena
    assert all(not sample['read'] for sample in erga_profile.get_samples())


@pytest.mark.parametrize(
    'changes, error',
    [
        ({'Library source': 'WRONG'}, 'Invalid value WRONG in column Library source'),
        (
            {'Library layout': 'SINGLE'},
            'indicates that only a single file and checksum are allowed',
        ),
        ({'Library name': ''}, 'Missing data detected in column Library name'),
        (
            {'File checksum': f'{"0" * 32},{"1" * 32}'},
            'Checksum mismatch for files',
        ),
    ],
    ids=['invalid_value', 'layout', 'missing_value', 'checksum'],
)
def test_invalid_reads_manifest_is_rejected(
    page: Page, erga_profile, accepted_samples, tmp_path, changes, error
):
    files = make_fastq_files()
    erga_profile.upload_data_files(files)
    path = write_reads_manifest(tmp_path, accepted_samples[0], files, **changes)
    upload_reads_manifest(page, erga_profile, path)

    expect(page.locator('.modal-dialog #sample_info')).to_contain_text(error)
    expect(page.locator('#save_read_button')).to_be_disabled()


def submit_first_record(page, table_id, action):
    dismiss_tour_if_present(page)
    page.locator(f'#{table_id} tbody tr td').nth(1).click()
    with page.expect_response('**/copo_forms/') as response:
        page.click(f'.copo-dt[data-action="{action}"]')
    feedback = response.value.json()['action_feedback']
    assert feedback['status'] == 'success', feedback


@pytest.mark.external
def test_reads_are_submitted_to_ena(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest, tmp_path
):
    sample = submit_samples_to_ena(page, erga_profile, manifest)[0]
    files = make_fastq_files()
    erga_profile.upload_data_files(files)
    path = write_reads_manifest(tmp_path, sample, files)
    upload_reads_manifest(page, erga_profile, path)
    page.click('#save_read_button')
    expect(page.locator('#read_table tbody')).to_contain_text(list(files)[0])

    submit_first_record(page, 'read_table', 'submit_read')
    poll_ena(
        lambda: erga_profile.get_samples()[0]['read'],
        lambda read: read['status'] == 'accepted',
    )
    [submission] = erga_profile.get_records('submission')
    assert submission['accessions']['run'][0]['accession'].startswith('ERR')


# -- Test ERGA assembly submission workflow --


def make_fasta(contigs=3, length=2000):
    return gzip.compress(
        ''.join(
            f'>contig{n}\n{"".join(random.choices("ACGT", k=length))}\n'
            for n in range(contigs)
        ).encode()
    )


def open_assembly_form(page, profile):
    open_component(page, profile, 'copo_assembly', 'assembly')
    page.click('.new-component-template')
    expect(page.locator('#submit_assembly_button')).to_be_enabled()


def fill_in_assembly_form(page, sample, file_name, coverage='30'):
    page.select_option('#id_sample', sample['sraAccession'])
    # The assembly name has to be unique
    page.fill('#id_assemblyname', f'playwright_{sample["sraAccession"]}')
    page.select_option('#id_assembly_type', 'isolate')
    page.fill('#id_program', 'Playwright assembler')
    page.fill('#id_platform', 'ILLUMINA')
    page.fill('#id_coverage', coverage)
    page.select_option('#id_fasta', file_name)


def test_assembly_is_saved(page: Page, erga_profile, accepted_samples):
    erga_profile.set_submission_in_progress('assembly')
    erga_profile.upload_data_files(
        {'playwright.fasta.gz': make_fasta(), 'playwright_r1.fastq.gz': b'not listed'}
    )
    sample = accepted_samples[1]
    run_accession = erga_profile.add_accepted_read(sample['SPECIMEN_ID'])

    open_assembly_form(page, erga_profile)
    expect(page.locator('#id_study')).to_have_value(
        erga_profile.get_records('submission')[0]['accessions']['project'][0][
            'accession'
        ]
    )
    # Only the files that can be used for a field are offered
    expect(page.locator('#id_fasta option')).to_have_text(
        ['None', 'playwright.fasta.gz']
    )
    # Only the runs of the chosen sample are offered. The first sample, which is
    # chosen when the form opens, has none.
    expect(page.locator('#id_run_ref option')).to_have_count(0)
    fill_in_assembly_form(page, sample, 'playwright.fasta.gz')
    expect(page.locator('#id_run_ref option')).to_have_text([run_accession])
    page.select_option('#id_run_ref', run_accession)
    page.click('#submit_assembly_button')

    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Assembly has been saved but not scheduled to submit', timeout=30000
    )
    name = f'playwright_{sample["sraAccession"]}'
    expect(page.locator('#assembly_table tbody')).to_contain_text(name)
    [assembly] = erga_profile.get_records('assembly')
    assert assembly['assemblyname'] == name
    assert assembly['sample'] == sample['sraAccession']
    assert assembly['run_ref'] == run_accession


@pytest.mark.parametrize(
    'content, coverage, error',
    [
        (make_fasta(), '', "Please input 'coverage' for 'genome' assembly."),
        (b'>contig\nACGT\n', '30', 'is not a valid .gz compressed file'),
    ],
    ids=['no_coverage', 'not_compressed'],
)
def test_invalid_assembly_is_rejected(
    page: Page, erga_profile, accepted_samples, content, coverage, error
):
    erga_profile.upload_data_files({'playwright.fasta.gz': content})
    open_assembly_form(page, erga_profile)
    fill_in_assembly_form(page, accepted_samples[0], 'playwright.fasta.gz', coverage)
    page.click('#submit_assembly_button')

    expect(page.locator('.modal-dialog #assembly_info')).to_contain_text(error)
    assert erga_profile.get_records('assembly') == []


@pytest.mark.external
def test_assembly_is_submitted_to_ena(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest
):
    sample = submit_samples_to_ena(page, erga_profile, manifest)[0]
    erga_profile.upload_data_files({'playwright.fasta.gz': make_fasta()})
    open_assembly_form(page, erga_profile)
    fill_in_assembly_form(page, sample, 'playwright.fasta.gz')
    page.click('#submit_assembly_button')
    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Assembly submission has been scheduled', timeout=30000
    )

    [assembly] = poll_ena(
        lambda: erga_profile.get_records('assembly'), lambda a: a.get('accession')
    )
    assert assembly['accession'].startswith('ERZ')


# -- Test ERGA barcoding submission workflow --

BARCODING_CHECKLIST = 'ERT000002'  # rRNA gene


def write_barcoding_manifest(directory, samples, **changes):
    rows = [
        {
            # Barcodes are told apart by their organism
            'Organism': f'Playwright organism {n}',
            'SPECIMEN_ID': sample['SPECIMEN_ID'],
            'TAXON_ID': sample['TAXON_ID'],
            'Is your organism from an environmental/metagenomic/uncultured sample? (yes/no)': 'no',
            'Sedimentation coefficient': '18S',
            'sequence': ''.join(random.choices('ACGT', k=600)),
            **changes,
        }
        for n, sample in enumerate(samples)
    ]
    return write_checklist_manifest(
        directory / 'barcoding.xlsx', BARCODING_CHECKLIST, rows
    )


def upload_barcoding_manifest(page, profile, path):
    open_component(page, profile, 'copo_taggedseq', 'taggedseq')
    page.select_option('#checklist_id', BARCODING_CHECKLIST, force=True)
    page.wait_for_load_state('networkidle')
    page.click('.new-taggedseq-spreadsheet-template')
    choose_manifest(page, BARCODING_CHECKLIST, path)


def save_barcodes(page, samples):
    expect(page.locator('#tagged_seq_parse_table tbody tr')).to_have_count(len(samples))
    page.click('#save_taggedseq_button')
    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Barcoding records are saved'
    )


def test_valid_barcoding_manifest_creates_barcodes(
    page: Page, erga_profile, accepted_samples, tmp_path
):
    path = write_barcoding_manifest(tmp_path, accepted_samples)
    upload_barcoding_manifest(page, erga_profile, path)
    save_barcodes(page, accepted_samples)

    # They stay pending until the user submits them
    barcodes = erga_profile.get_records('taggedseq')
    specimen_ids = [sample['SPECIMEN_ID'] for sample in accepted_samples]
    assert sorted(b['SPECIMEN_ID'] for b in barcodes) == specimen_ids
    assert {b['status'] for b in barcodes} == {'pending'}
    for specimen_id in specimen_ids:
        expect(page.locator('#tagged_seq_table tbody')).to_contain_text(specimen_id)


@pytest.mark.parametrize(
    'changes, error',
    [
        (
            {'Sedimentation coefficient': '99S'},
            'Invalid value 99S in column Sedimentation coefficient',
        ),
        ({'sequence': ''}, 'Missing data detected in column sequence'),
    ],
    ids=['invalid_value', 'missing_value'],
)
def test_invalid_barcoding_manifest_is_rejected(
    page: Page, erga_profile, accepted_samples, tmp_path, changes, error
):
    path = write_barcoding_manifest(tmp_path, accepted_samples, **changes)
    upload_barcoding_manifest(page, erga_profile, path)

    expect(page.locator('.modal-dialog #tagged_seq_info')).to_contain_text(error)
    expect(page.locator('#save_taggedseq_button')).to_be_disabled()
    assert erga_profile.get_records('taggedseq') == []


@pytest.mark.external
def test_barcodes_are_submitted_to_ena(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest, tmp_path
):
    samples = submit_samples_to_ena(page, erga_profile, manifest)[:1]
    path = write_barcoding_manifest(tmp_path, samples, Organism='Homo sapiens')
    upload_barcoding_manifest(page, erga_profile, path)
    save_barcodes(page, samples)
    submit_first_record(page, 'tagged_seq_table', 'submit_tagged_seq')

    poll_ena(
        lambda: erga_profile.get_records('taggedseq'), lambda b: b.get('accession')
    )


# -- Test ERGA sequence annotation submission workflow --

VALID_GFF3 = (
    '##gff-version 3\n'
    '##sequence-region contig0 1 2000\n'
    '##species https://www.ebi.ac.uk/ena/taxonomy/rest/tax-id/9606\n'
    'contig0\tplaywright\tgene\t1\t900\t.\t+\t.\tID=gene1\n'
)


def open_annotation_form(page, profile, annotation_type):
    open_component(page, profile, 'copo_seq_annotation', 'seqannotation')
    page.click('.new-component-template')
    expect(page.locator('#submit_annotation_button')).to_be_enabled()
    if annotation_type != 'sequence_annotation':
        # The files on offer are reloaded for the chosen type
        with page.expect_response(f'**?annotation_type={annotation_type}'):
            page.select_option('#id_annotation_type', annotation_type)
    page.fill('#id_title', 'Playwright annotation')
    page.fill('#id_description', 'An annotation made by a Playwright test')


def choose_annotation_file(page, file_name, file_type):
    page.select_option('#id_annotation_files-0-file', file_name)
    page.select_option('#id_annotation_files-0-type', file_type)


def test_decoupled_annotation_is_saved(page: Page, erga_profile, accepted_samples):
    erga_profile.set_submission_in_progress('seq_annotation')
    file_name = 'playwright.gff3.gz'
    erga_profile.upload_data_files({file_name: gzip.compress(VALID_GFF3.encode())})
    open_annotation_form(page, erga_profile, 'decoupled_annotation')
    page.fill('#id_primary_id', 'GCA_000000001.1')
    choose_annotation_file(page, file_name, 'gff3')
    page.click('#submit_annotation_button')

    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Annotation has been saved but not scheduled to submit', timeout=30000
    )
    expect(page.locator('#seqannotation_table tbody')).to_contain_text(
        'Playwright annotation'
    )
    [annotation] = erga_profile.get_records('seqannotation')
    assert annotation['primary_id'] == 'GCA_000000001.1'
    assert annotation['filenames'] == [file_name]


def test_decoupled_annotation_with_invalid_gff3_is_rejected(
    page: Page, erga_profile, accepted_samples
):
    file_name = 'playwright.gff3.gz'
    content = VALID_GFF3.replace('##gff-version 3\n', '')
    erga_profile.upload_data_files({file_name: gzip.compress(content.encode())})
    open_annotation_form(page, erga_profile, 'decoupled_annotation')
    page.fill('#id_primary_id', 'GCA_000000001.1')
    choose_annotation_file(page, file_name, 'gff3')
    page.click('#submit_annotation_button')

    expect(page.locator('.modal-dialog #annotation_info')).to_contain_text(
        "The first line must be '##gff-version 3'"
    )
    assert erga_profile.get_records('seqannotation') == []


def test_sequence_annotation_file_must_match_its_type(
    page: Page, erga_profile, accepted_samples
):
    file_name = 'playwright.tab.gz'
    erga_profile.upload_data_files({file_name: gzip.compress(b'contig0\t1\t900\n')})
    open_annotation_form(page, erga_profile, 'sequence_annotation')
    page.select_option('#id_sample', accepted_samples[0]['sraAccession'])
    choose_annotation_file(page, file_name, 'gff')
    page.click('#submit_annotation_button')

    expect(page.locator('.modal-dialog #annotation_info')).to_contain_text(
        'does not match its file type'
    )
    assert erga_profile.get_records('seqannotation') == []


@pytest.mark.external
def test_sequence_annotation_is_submitted_to_ena(
    page: Page, ena_dev_sandbox, tolid_test_service, erga_profile, manifest
):
    sample = submit_samples_to_ena(page, erga_profile, manifest)[0]
    file_name = 'playwright.tab.gz'
    erga_profile.upload_data_files({file_name: gzip.compress(b'contig0\t1\t900\n')})
    open_annotation_form(page, erga_profile, 'sequence_annotation')
    page.select_option('#id_sample', sample['sraAccession'])
    choose_annotation_file(page, file_name, 'tab')
    page.click('#submit_annotation_button')
    expect(page.locator('#page_alert_panel')).to_contain_text(
        'Annotation submission has been scheduled', timeout=30000
    )

    [annotation] = poll_ena(
        lambda: erga_profile.get_records('seqannotation'), lambda a: a.get('accession')
    )
    assert annotation['accession'].startswith('ERZ')
