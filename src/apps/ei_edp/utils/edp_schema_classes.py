import os
import re
import uuid
from collections import Counter
from io import BytesIO

import pandas as pd
import requests
from django.conf import settings
from openpyxl import load_workbook
from openpyxl.comments import Comment
from openpyxl.styles import (
    Alignment,
    Border,
    Font,
    NamedStyle,
    PatternFill,
    Protection,
    Side,
)
from openpyxl.utils.cell import get_column_letter
from openpyxl.workbook.protection import WorkbookProtection
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.formula import ArrayFormula

from common.dal.profile_da import Profile
from common.dal.schema_da import Schemas
from common.utils.notifications import notify_schema_status
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaHandler,
    DefaultSchemaSpreadsheet,
)

from .constants import (
    BIOSAMPLE_ACCESSION,
    CHOICE,
    EDP_SCHEMA_NAME,
    HEALTH_SAFETY,
    LIMS_HEALTH_AND_SAFETY,
    LIMS_SAMPLE_RETURN,
    PROFILE_BUDGET_HOLDER,
    PROFILE_RELATED_PIP,
    PROFILE_SAPIO_PROJECT_ID,
    PROFILE_USER_ID,
    REQUIRED_LIMS_MANIFEST_WORKSHEETS,
    SAMPLE_ID,
    SAMPLE_METADATA_SECTIONS,
    SAMPLE_RETURN,
    SCIENTIFIC_NAME,
    SECTION_THIS_PROFILE,
    STUDY_ID,
    SUBMITTER_SAMPLE_REFERENCE,
    TAXON_ID,
    TERM_ACCESS,
    TERM_DESCRIPTION,
    TERM_LABEL,
    TERM_LENGTH,
    TERM_NAME,
    TERM_REGEX,
    TERM_TYPE,
    USER_EMAIL,
    WORKSHEET_SAMPLE_METADATA,
)
from .lims import get_lims_adapter
from .linked_samples import get_linked_sample_sections
from .sample_batches import (
    find_batch,
    find_batch_by_study_id,
    get_batch_study_id,
    get_linked_samples,
    get_sample_batches,
    is_existing_samples_batch,
    resolve_batch_id,
)
from .validation_messages import MESSAGES

# The name of a BioSample listed in a LIMS manifest's `sample_metadata` worksheet
SAMPLE_NAME = 'sample_name'
# Columns of the `sample_metadata` worksheet. The first one is the key that
# the other sample details in the LIMS manifest are looked up by.
SAMPLE_METADATA_COLUMNS = [
    SUBMITTER_SAMPLE_REFERENCE,
    SAMPLE_NAME,
    BIOSAMPLE_ACCESSION,
    TAXON_ID,
    SCIENTIFIC_NAME,
]
SAMPLE_METADATA_LAST_COLUMN = get_column_letter(len(SAMPLE_METADATA_COLUMNS))
# A dropdown menu lists every cell of a range so, the section headings would be
# in it too. The references are therefore repeated without them in a hidden column.
SAMPLE_METADATA_DROPDOWN_COLUMN = get_column_letter(len(SAMPLE_METADATA_COLUMNS) + 1)
# The LIMS manifest columns filled in from the `sample_metadata` worksheet
# by the sample chosen, with their column numbers in that worksheet
SAMPLE_METADATA_LOOKUP_COLUMNS = {
    column: SAMPLE_METADATA_COLUMNS.index(column) + 1
    for column in (BIOSAMPLE_ACCESSION, TAXON_ID, SCIENTIFIC_NAME)
}


def _as_text(value):
    # pandas reads a column of whole numbers with gaps as floats e.g. 3702.0
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value if value is not None else '').strip()


def get_manifest_biosamples(batch, copo_samples_df):
    '''The BioSamples offered in a batch's LIMS manifest, once each.

    A batch of existing samples offers the BioSamples linked to it. Other
    batches offer the profile's COPO samples that have been submitted to ENA
    (`copo_samples_df`, whose `submitter_sample_reference` is the sample name).
    '''
    if batch and is_existing_samples_batch(batch):
        records = get_linked_samples(batch)
    elif copo_samples_df is not None and not copo_samples_df.empty:
        records = [
            {**record, SAMPLE_NAME: record.get(SUBMITTER_SAMPLE_REFERENCE, '')}
            for record in copo_samples_df.astype(object).fillna('').to_dict('records')
        ]
    else:
        records = []

    biosamples = {}
    for record in records:
        accession = _as_text(record.get(BIOSAMPLE_ACCESSION))
        if accession and accession not in biosamples:
            biosamples[accession] = {
                BIOSAMPLE_ACCESSION: accession,
                SAMPLE_NAME: _as_text(record.get(SAMPLE_NAME)),
                TAXON_ID: _as_text(record.get(TAXON_ID)),
                SCIENTIFIC_NAME: _as_text(record.get(SCIENTIFIC_NAME)),
            }
    return list(biosamples.values())


def add_submitter_references(biosamples, reference_regex=''):
    '''Give each BioSample the `Submitter Sample Reference` that it is chosen by.

    It is the sample's name. The accession is used instead if there is no name,
    if the name is not a valid reference (names from ENA can be long) or if the
    name is not unique as the wrong sample's details would then be looked up.
    '''
    # Spreadsheet lookups ignore case
    uses = Counter(
        value
        for biosample in biosamples
        for value in {
            biosample[SAMPLE_NAME].lower(),
            biosample[BIOSAMPLE_ACCESSION].lower(),
        }
    )

    def get_reference(biosample):
        name = biosample[SAMPLE_NAME]
        is_valid = name and re.match(reference_regex, name)
        if is_valid and uses[name.lower()] == 1:
            return name
        return biosample[BIOSAMPLE_ACCESSION]

    return [
        {**biosample, SUBMITTER_SAMPLE_REFERENCE: get_reference(biosample)}
        for biosample in biosamples
    ]


def write_sample_metadata(worksheet, biosamples, sections):
    '''List the BioSamples under a heading for where they are from.

    `sections` maps their accessions to the headings.
    '''
    worksheet.protection.sheet = True
    worksheet.append(SAMPLE_METADATA_COLUMNS)
    references = []
    for section in SAMPLE_METADATA_SECTIONS:
        section_biosamples = [
            biosample
            for biosample in biosamples
            if sections[biosample[BIOSAMPLE_ACCESSION]] == section
        ]
        if not section_biosamples:
            continue
        worksheet.append([section])
        for column in range(1, len(SAMPLE_METADATA_COLUMNS) + 1):
            cell = worksheet.cell(row=worksheet.max_row, column=column)
            cell.font = Font(bold=True)
            cell.fill = PatternFill(fgColor='D3D3D3', fill_type='solid')
        for biosample in section_biosamples:
            worksheet.append([biosample[column] for column in SAMPLE_METADATA_COLUMNS])
            references.append(biosample[SUBMITTER_SAMPLE_REFERENCE])

    for row, reference in enumerate(references, 2):
        worksheet[f'{SAMPLE_METADATA_DROPDOWN_COLUMN}{row}'] = reference
    for column in range(1, len(SAMPLE_METADATA_COLUMNS) + 1):
        worksheet.column_dimensions[get_column_letter(column)].width = 28
    worksheet.column_dimensions[SAMPLE_METADATA_DROPDOWN_COLUMN].hidden = True


def get_submitted_sample_ids(project_id, schemas):
    '''This function returns the IDs of samples from a Sapio LIMS project
    that have already been submitted.

    A sample counts as being submitted once its `Submitter Sample Reference` has been
    written to the LIMS (in Sapio, it is called `C_CustomerSampleName`). It is left out of
    new manifests and kept when a later manifest is uploaded without it.
    '''
    return set(get_submitted_sample_references(project_id, schemas))


def get_submitted_sample_references(project_id, schemas):
    '''This function maps the ID of each submitted sample in a Sapio LIMS
    project to its `Submitter Sample Reference`.

    A submitted sample can be uploaded again to update its details in the
    LIMS but, its `Submitter Sample Reference` must stay the same.
    '''
    if not project_id:
        return {}
    return {
        str(record[SAMPLE_ID]): str(record[SUBMITTER_SAMPLE_REFERENCE]).strip()
        for record in get_lims_adapter().get_project_samples(project_id, schemas)
        if record.get(SAMPLE_ID) and record.get(SUBMITTER_SAMPLE_REFERENCE)
    }


def get_pending_batch_samples(profile, batch_id, schemas):
    '''This function returns the samples of one of the profile's batches
    that are yet to be submitted to the LIMS. These are the samples that
    the batch's downloaded blank manifest will list.
    '''
    return [
        record
        for record in get_lims_adapter().get_batch_samples(profile, batch_id, schemas)
        if not record.get(SUBMITTER_SAMPLE_REFERENCE)
    ]


class EDPSchemaHandler(DefaultSchemaHandler):
    sample_name_field = SUBMITTER_SAMPLE_REFERENCE

    # A LIMS manifest only needs the batch's samples to have been
    # submitted first, not data files
    requires_data_files = False

    def get_checklist_filter_values(self, profile):
        # The values to filter by (e.g. the sample type) are kept on each batch
        # of samples so, a checklist is offered if it matches any of the batches
        return get_sample_batches(profile) or [profile]

    def get_page_context(self, profile, checklist_ids_by_filter):
        # Each batch of samples has a LIMS manifest and can only
        # use the checklists for its sample type
        from . import edp_utils
        from .profile_type_hooks import get_batch_manifest_group

        checklist_ids_by_batch = {
            filter_values['batch_id']: checklist_ids
            for filter_values, checklist_ids in checklist_ids_by_filter
            if 'batch_id' in filter_values
        }
        described_batches = [
            {
                **batch,
                'checklist_ids': ','.join(
                    checklist_ids_by_batch.get(batch['batch_id'], [])
                ),
            }
            for batch in edp_utils.describe_upload_batches(profile)
        ]
        return {
            'manifest_group': get_batch_manifest_group(
                described_batches,
                'The batch of samples that a LIMS manifest is for',
                lambda batch: batch['name'],
            )
        }

    def check_blank_manifest(self, profile, request_data):
        # Samples must be submitted before a blank LIMS manifest can be
        # downloaded and some of the chosen batch's samples must still be
        # remaining to be submitted to the LIMS
        from . import edp_utils

        feedback = edp_utils.check_edp_samples_submitted(profile=profile)
        if feedback['status'] != 'success':
            return feedback
        return edp_utils.check_lims_blank_manifest(
            profile=profile, batch_id=request_data.get('batch_id', '')
        )

    def check_manifest_upload(self, profile, request_data):
        # Samples must be submitted before a LIMS manifest describing them can be uploaded
        from . import edp_utils

        return edp_utils.check_edp_samples_submitted(profile=profile)

    def write_manifest(
        self,
        schema_definition,
        profile_id=None,
        checklist_id=None,
        schema_record=None,
        file_path=None,
        format='xlsx',
        request=None,
    ):
        schema_name = schema_definition['name']
        schemas = schema_definition['schemas']
        checklists = schema_definition['checklists']
        # component_names = schema_definition["components"]

        # LIMS manifests are only generated for a profile's batch of samples so,
        # unlike other schemas, no blank manifest file is written when the
        # schema is updated (as it does not pass a profile or a file).
        if not profile_id and file_path is None:
            return

        profile = Profile().get_record(profile_id)
        if not profile:
            raise Exception(
                MESSAGES['profile_not_found'].format(
                    profile_id=profile_id, profile_title=''
                )
            )

        sapio_project_id = profile.get(PROFILE_SAPIO_PROJECT_ID, None)

        # Sample rows in LIMS manifests originate from the Sapio project so, without
        # Sapio project, there is nothing for the user to fill in.
        if not sapio_project_id:
            raise Exception(MESSAGES['missing_sapio_project'])

        # Each batch of samples has its LIMS manifest so, the manifest is
        # for the batch chosen on the page (or the profile's only batch)
        batch_id = resolve_batch_id(
            profile, request.GET.get('batch_id', '') if request is not None else ''
        )
        if not batch_id:
            raise Exception(MESSAGES['select_sample_batch'])
        batch = find_batch(profile, batch_id)

        # A blank manifest will only list the batch's samples that are yet to be
        # submitted like when the batch's sample count has increased.
        # Submitted samples can be updated by uploading their original
        # manifest again with amendments.
        lims_sample_records = get_pending_batch_samples(profile, batch_id, schemas)
        if not lims_sample_records:
            raise Exception(MESSAGES['all_samples_submitted'])
        lims_project_metadata = get_lims_adapter().get_project_metadata(
            sapio_project_id
        )

        # Cell formats
        alignment = Alignment(wrap_text=True, vertical='center', horizontal='center')
        font = Font(bold=True)
        bolder = Border(
            left=Side(style='medium'),
            right=Side(style='medium'),
            top=Side(style='medium'),
            bottom=Side(style='medium'),
        )
        mandatory_style = NamedStyle(name='mandatory_style')
        mandatory_style.font = font
        mandatory_style.fill = PatternFill(fgColor='A6C875', fill_type='solid')
        mandatory_style.alignment = alignment
        mandatory_style.border = bolder
        optional_style = NamedStyle(name='optional_style')
        optional_style.font = font
        optional_style.fill = PatternFill(fgColor='90D5FF', fill_type='solid')
        optional_style.alignment = alignment
        optional_style.border = bolder
        protected_style = NamedStyle(name='protected_style')
        protected_style.font = font
        protected_style.fill = PatternFill(fgColor='D3D3D3', fill_type='solid')
        protected_style.alignment = alignment
        protected_style.border = bolder
        component_title_style = NamedStyle(name='component_title_style')
        component_title_style.font = Font(bold=True, size=16)
        component_title_style.alignment = Alignment(
            horizontal='center', vertical='center'
        )
        component_title_style.border = bolder
        component_title_style.fill = PatternFill(fgColor='FFBF00', fill_type='solid')

        version = settings.MANIFEST_VERSION.get(schema_name, str())
        if version:
            version = '_v' + version

        # openpyxl can only open a local file so, a template that is read
        # from the COPO-schemas repository is downloaded first
        template = settings.COPO_SCHEMA_TEMPLATE_URL[EDP_SCHEMA_NAME]['url']
        if template.startswith(('http://', 'https://')):
            response = requests.get(template, timeout=30)
            response.raise_for_status()
            template = BytesIO(response.content)
        workbook = load_workbook(template)
        worksheet_sample = workbook['sample']

        worksheet_sample['C4'] = profile.get(PROFILE_BUDGET_HOLDER, '')
        # The batch's study ID tells its LIMS manifest apart from other batches'
        worksheet_sample['C5'] = get_batch_study_id(profile, batch_id)
        # The batch's Jira PIP is only for reference. It is not stored in Sapio on manifest upload.
        worksheet_sample['F5'] = (find_batch(profile, batch_id) or {}).get(
            PROFILE_RELATED_PIP, ''
        )

        if lims_project_metadata:
            worksheet_sample['L9'] = lims_project_metadata.get(LIMS_HEALTH_AND_SAFETY)
            worksheet_sample['L9'].protection = Protection(locked=False)
            if LIMS_SAMPLE_RETURN in lims_project_metadata:
                worksheet_sample['L8'] = lims_project_metadata.get(LIMS_SAMPLE_RETURN)
                worksheet_sample['L8'].protection = Protection(locked=False)

        worksheet_helper = workbook['How to complete the manifest']
        worksheet_helper.protection.sheet = True

        for checklist in checklists.keys():
            if checklist_id and checklist_id != checklist:
                continue

            schema_checklist = checklist
            if not checklist_id or file_path is None:
                file_path = os.path.join(
                    settings.MANIFEST_PATH,
                    settings.MANIFEST_FILE_NAME.format(
                        schema_name + '_' + checklist, version
                    ),
                )

            worksheet_helper_current_row = 4
            for component_name, schema in schemas.items():

                component_data_df = pd.DataFrame()

                if schema_record is not None:
                    component_data_df = pd.DataFrame.from_records(
                        schema_record['components'].get(component_name, [])
                    )

                worksheet_helper_current_row += 1

                component_schema_df = pd.DataFrame.from_records(schema)
                component_schema_df = component_schema_df.drop(
                    component_schema_df[
                        pd.isna(component_schema_df[schema_checklist])
                    ].index
                )
                if component_schema_df.empty:
                    continue

                # pandas 3 refuses to fill a float64 column with "" (raises
                # TypeError); cast to object first so blank cells fill cleanly.
                component_schema_df = component_schema_df.astype(object).fillna('')
                if component_name == 'sample':
                    # The schema describes the reference as text to be typed in but,
                    # users choose each LIMS sample's reference from a dropdown
                    # menu. Several LIMS samples can be from the same BioSample.
                    component_schema_df.loc[
                        component_schema_df[TERM_NAME] == SUBMITTER_SAMPLE_REFERENCE,
                        TERM_DESCRIPTION,
                    ] = MESSAGES['submitter_sample_reference_description']
                component_schema_df[CHOICE] = component_schema_df[
                    component_schema_df[TERM_TYPE].isin(['enum', 'suggested_enum'])
                ][TERM_NAME].apply(
                    lambda x: schema_definition.get('enums', []).get(x, [])
                )

                cell_component_title = worksheet_helper.cell(
                    row=worksheet_helper_current_row, column=1
                )
                cell_component_title.value = component_name.upper() + ' DETAILS'
                cell_component_title.style = component_title_style
                cell_component_title_blank = worksheet_helper.cell(
                    row=worksheet_helper_current_row, column=2
                )
                cell_component_title_blank.border = bolder

                worksheet_helper_current_row += 1

                for _, field in component_schema_df.iterrows():

                    if field[TERM_ACCESS] == 'protected':
                        continue

                    label = field[TERM_LABEL]
                    description = field.get(TERM_DESCRIPTION, label)

                    cell = worksheet_helper.cell(
                        row=worksheet_helper_current_row, column=1
                    )
                    cell.value = label
                    cell.alignment = Alignment(
                        wrap_text=True, vertical='top', horizontal='left'
                    )
                    if field[schema_checklist] == 'M':
                        cell.style = mandatory_style
                    elif field[schema_checklist] == 'O':
                        cell.style = optional_style
                    if field[TERM_ACCESS] == 'protected':
                        cell.style = protected_style

                    cell_desc = worksheet_helper.cell(
                        row=worksheet_helper_current_row, column=2
                    )
                    cell_desc.value = description
                    cell_desc.alignment = Alignment(
                        wrap_text=True, vertical='top', horizontal='left'
                    )
                    cell_desc.border = bolder

                    worksheet_helper_current_row += 1

                if component_name == 'sample':
                    sapio_component_data_df = pd.DataFrame.from_records(
                        lims_sample_records
                    )

                    # The BioSamples that the LIMS samples can be from, listed in the
                    # dropdown menu of the `submitter_sample_reference` column
                    reference_regex = next(
                        (
                            field.get(TERM_REGEX)
                            for field in schema
                            if field[TERM_NAME] == SUBMITTER_SAMPLE_REFERENCE
                        ),
                        '',
                    )
                    biosamples = add_submitter_references(
                        get_manifest_biosamples(batch, component_data_df),
                        # A blank cell in the schema is read as `nan`
                        reference_regex if isinstance(reference_regex, str) else '',
                    )
                    if is_existing_samples_batch(batch):
                        user = getattr(request, 'user', None)
                        sections = get_linked_sample_sections(
                            profile,
                            get_linked_samples(batch),
                            user.id if user else profile.get(PROFILE_USER_ID),
                        )
                    else:
                        sections = {
                            biosample[BIOSAMPLE_ACCESSION]: SECTION_THIS_PROFILE
                            for biosample in biosamples
                        }
                    write_sample_metadata(
                        workbook.create_sheet(WORKSHEET_SAMPLE_METADATA),
                        biosamples,
                        sections,
                    )
                    component_data_df = sapio_component_data_df

                # Individual libraries have one index per sample so, the `Sample ID`
                # is prefilled with a row for each LIMS sample. For a pool of libraries,
                # the user overwrites it with the `Sample ID` of the pool.
                if component_name == 'index' and component_data_df.empty:
                    component_data_df = pd.DataFrame(
                        {
                            SAMPLE_ID: [
                                record.get(SAMPLE_ID, '')
                                for record in lims_sample_records
                            ]
                        }
                    )

                if component_name == 'study':
                    continue

                title_row = 1
                if component_name == 'sample':
                    worksheet = workbook[component_name]
                    title_row = 28
                else:
                    worksheet = workbook.create_sheet(component_name)
                    title_row = 1

                worksheet.protection.sheet = True
                column_index = 0
                # The column holding the submitter sample reference (the VLOOKUP key).
                # It is found before the columns are written because the lookup
                # columns can come before it.
                term_names = list(component_schema_df[TERM_NAME])
                key_column_letter = (
                    get_column_letter(term_names.index(SUBMITTER_SAMPLE_REFERENCE) + 1)
                    if SUBMITTER_SAMPLE_REFERENCE in term_names
                    else ''
                )
                for _, field in component_schema_df.iterrows():
                    column_index += 1
                    name = field[TERM_LABEL]
                    cell = worksheet.cell(row=title_row, column=column_index)
                    cell.value = name
                    description = field.get(TERM_DESCRIPTION, name)
                    if description:
                        comment = Comment(field.get(TERM_DESCRIPTION, name), 'COPO')
                        cell.comment = comment
                    if field[checklist] == 'M':
                        cell.style = mandatory_style
                    elif field[checklist] == 'O':
                        cell.style = optional_style
                    if field[TERM_ACCESS] == 'protected':
                        cell.style = protected_style
                        if title_row > 1:
                            cell_highlight = worksheet.cell(
                                row=title_row - 1, column=column_index
                            )
                            cell_highlight.fill = protected_style.fill
                    elif field[TERM_ACCESS] == 'hidden':
                        worksheet.column_dimensions[
                            get_column_letter(column_index)
                        ].hidden = True
                    else:
                        # unprotect the cell of the column
                        # Sample rows come from the LIMS but, a pool of libraries can have
                        # more indexes than samples so, the other worksheets unprotect the
                        # same rows as the data validations
                        unprotected_row_count = (
                            len(lims_sample_records)
                            if component_name == 'sample'
                            else 1000 - title_row
                        )
                        for i in range(1, unprotected_row_count + 1):
                            cell_under_column = worksheet.cell(
                                row=title_row + i, column=column_index
                            )
                            cell_under_column.protection = Protection(locked=False)

                    worksheet.column_dimensions[
                        get_column_letter(column_index)
                    ].width = 17.83

                    type = field.get(TERM_TYPE, 'string')
                    formula1 = None
                    is_reference_key = (
                        component_name == 'sample'
                        and field[TERM_NAME] == SUBMITTER_SAMPLE_REFERENCE
                    )
                    if type in ['enum', 'suggested_enum'] or is_reference_key:
                        # Create a data-validation object with list validation
                        if is_reference_key:
                            # The references listed in the `sample_metadata` worksheet. The
                            # range has no blank cells because a spreadsheet application
                            # might accept any value if it does.
                            column = SAMPLE_METADATA_DROPDOWN_COLUMN
                            last_row = max(len(biosamples), 1) + 1
                            formula1 = f'{WORKSHEET_SAMPLE_METADATA}!${column}$2:${column}${last_row}'

                        else:
                            options = field[CHOICE]
                            if options:
                                formula1 = '"' + ','.join(options) + '"'

                        if formula1:
                            dv = DataValidation(
                                type='list',
                                formula1=formula1,
                                allow_blank=True,
                                # prompt = description if description else "",
                            )
                            if is_reference_key:
                                # Values that are not in the dropdown menu are refused
                                dv.showErrorMessage = True
                                dv.errorTitle = name
                                dv.error = MESSAGES[
                                    'submitter_sample_reference_not_listed'
                                ]
                            # Add the data-validation object to the worksheet
                            cell_start_end = '%s%d:%s%d' % (
                                get_column_letter(column_index),
                                title_row + 1,
                                get_column_letter(column_index),
                                1000,
                            )
                            worksheet.add_data_validation(dv)
                            dv.add(cell_start_end)
                    elif type == 'string':
                        length = field[TERM_LENGTH]
                        if length and int(length) > 0:
                            cell_start_end = '%s%d:%s%d' % (
                                get_column_letter(column_index),
                                title_row + 1,
                                get_column_letter(column_index),
                                1000,
                            )
                            dv = DataValidation(
                                type='textLength',
                                operator='lessThanOrEqual',
                                formula1=str(length),
                                allow_blank=True,
                                prompt='Please input the value with length less than or equal to '
                                + str(length),
                                # TBC stop on error
                            )
                            # Add the data-validation object to the worksheet
                            worksheet.add_data_validation(dv)
                            dv.add(cell_start_end)

                    # The columns filled in from the `sample_metadata` worksheet
                    # by the reference chosen in each row
                    lookup_mapping = (
                        SAMPLE_METADATA_LOOKUP_COLUMNS
                        if component_name == 'sample' and key_column_letter
                        else {}
                    )

                    data_row_index = title_row
                    for _, row in component_data_df.iterrows():
                        data_row_index += 1
                        # Lookup columns are filled in by an array formula as shown below below
                        if field[TERM_NAME] in lookup_mapping:
                            continue
                        cell = worksheet.cell(row=data_row_index, column=column_index)
                        cell.value = row.get(field[TERM_NAME], '')
                        if is_reference_key:
                            # Kept as text because a reference made of digits would
                            # otherwise become a number and not be found by the lookup
                            cell.number_format = '@'

                    if field[TERM_NAME] in lookup_mapping:
                        column_letter = get_column_letter(column_index)
                        # Exact-match VLOOKUP keyed on the submitter sample reference column
                        lookup_index = lookup_mapping[field[TERM_NAME]]
                        key_range = f'{key_column_letter}{title_row + 1}:{key_column_letter}{data_row_index}'
                        worksheet[f'{column_letter}{title_row + 1}'] = ArrayFormula(
                            f'{column_letter}{title_row + 1}:{column_letter}{data_row_index}',
                            # An appropriate error message is shown to users when a
                            # submitter sample reference is missing or unknown
                            # rather than the default and automatic value `#N/A`
                            # NB: Double quotes must be used in spreadsheet formulas not single quotes.
                            f'=IF({key_range}="","{MESSAGES["lookup_missing_submitter_sample_reference"]}",'
                            f'IFERROR(VLOOKUP({key_range},{WORKSHEET_SAMPLE_METADATA}!$A:${SAMPLE_METADATA_LAST_COLUMN},{lookup_index},FALSE),'
                            f'"{MESSAGES["lookup_unknown_submitter_sample_reference"]}"))',
                        )

        # Move the `sample_metadata` worksheet to the end
        if WORKSHEET_SAMPLE_METADATA in workbook.sheetnames:
            workbook.move_sheet(
                WORKSHEET_SAMPLE_METADATA,
                offset=len(workbook.sheetnames)
                - 1
                - workbook.sheetnames.index(WORKSHEET_SAMPLE_METADATA),
            )

        # The `openpyxl` library cannot evaluate formulas so the spreadsheet application
        # is asked to recalculate on open to prevent the `VLOOKUP` formula cells from showing no value
        workbook.calculation.fullCalcOnLoad = True

        # Password-protect locked sheets with a random password
        # so that users cannot unlock them to edit locked cells
        sheet_password = uuid.uuid4().hex
        for worksheet in workbook.worksheets:
            if worksheet.protection.sheet:
                worksheet.protection.password = sheet_password
        # Worksheets cannot be renamed, deleted, moved or added either since the
        # dropdown menu and lookups need the `sample_metadata` worksheet
        workbook.security = WorkbookProtection(
            workbookPassword=sheet_password, lockStructure=True
        )

        workbook.save(file_path)

    def carry_over_existing_rows(
        self, profile_id, schemas, existing_record, schema_record
    ):
        # Keep the rows of samples that have already been submitted to the Sapio's LIMS that a
        # downloaded manifest leaves out after the sample count has been increased
        for component_name, existing_component_data in existing_record[
            'components'
        ].items():
            component_data_df = schema_record['components'].get(component_name)

            if component_data_df is None or not existing_component_data:
                continue
            rows_to_keep_df = self._get_rows_to_keep(
                profile_id,
                schemas,
                pd.DataFrame.from_records(existing_component_data),
                component_data_df,
            )
            if rows_to_keep_df.empty:
                continue

            # Merge the manifest's columns back into the existing record
            rows_to_keep_df = rows_to_keep_df[
                [c for c in component_data_df.columns if c in rows_to_keep_df.columns]
            ]
            schema_record['components'][component_name] = (
                pd.concat([rows_to_keep_df, component_data_df], ignore_index=True)
                .astype(object)
                .fillna('')
            )

    def _get_rows_to_keep(self, profile_id, schemas, existing_data_df, new_data_df):
        # Get rows of samples that already exist and have been submitted already
        # to Sapio's LIMS that a manifest upload tends to leave out
        if SAMPLE_ID not in existing_data_df.columns:
            return existing_data_df.iloc[0:0]

        if not hasattr(self, '_submitted_sample_ids'):
            profile = Profile().get_record(profile_id) or {}
            self._submitted_sample_ids = get_submitted_sample_ids(
                profile.get(PROFILE_SAPIO_PROJECT_ID, ''), schemas
            )

        sample_ids = existing_data_df[SAMPLE_ID].astype(str)
        uploaded_sample_ids = (
            set(new_data_df[SAMPLE_ID].astype(str))
            if SAMPLE_ID in new_data_df.columns
            else set()
        )

        return existing_data_df[
            sample_ids.isin(self._submitted_sample_ids)
            & ~sample_ids.isin(uploaded_sample_ids)
        ]


class EDPSchemaSpreadsheet(DefaultSchemaSpreadsheet):
    def load_manifest(self, m_format):
        self.data = {}
        if self.profile_id is not None:
            notify_schema_status(
                data={'profile_id': self.profile_id},
                msg='Loading...',
                action='info',
                html_id=self.info_html_id,
                checklist_id=self.checklist_id,
            )
            workbook = load_workbook(self.file, data_only=True)
            profile = Profile().get_record(self.profile_id)
            sample_ws = workbook['sample']
            study_id = str(sample_ws['C5'].value or '').strip()
            batch = find_batch_by_study_id(profile, study_id)
            sapio_project_id = profile.get(PROFILE_SAPIO_PROJECT_ID, '')
            if sample_ws['E6'].value:
                emails = str(sample_ws['E6'].value).strip()
            else:
                emails = ''
            is_returned = sample_ws['L8'].value
            health_safety = sample_ws['L9'].value

            # The study ID must be one of the profile's batches' study IDs
            if not batch:
                notify_schema_status(
                    data={'profile_id': self.profile_id},
                    msg=(
                        MESSAGES['incorrect_project_id'].format(study_id=study_id)
                        if study_id
                        else MESSAGES['missing_project_id']
                    ),
                    action='error',
                    html_id=self.info_html_id,
                    checklist_id=self.checklist_id,
                )
                return False

            study_dict = [
                {
                    STUDY_ID: study_id,
                    USER_EMAIL: emails,
                    SAMPLE_RETURN: is_returned,
                    HEALTH_SAFETY: health_safety,
                }
            ]
            study_df = pd.DataFrame.from_records(study_dict)
            self.data['study'] = study_df
            self.new_data['study'] = study_df

            for sheetname in workbook.sheetnames:
                if sheetname in REQUIRED_LIMS_MANIFEST_WORKSHEETS:
                    continue
                if sheetname not in self.schemas:
                    notify_schema_status(
                        data={'profile_id': self.profile_id},
                        msg=MESSAGES['invalid_worksheet_in_manifest'].format(
                            sheet_name=sheetname
                        ),
                        action='error',
                        html_id=self.info_html_id,
                        checklist_id=self.checklist_id,
                    )
                    return False
                component_ws = workbook[sheetname]
                if sheetname == 'sample':
                    component_data = self._get_ws_rows(component_ws, min_row=28)
                else:
                    component_data = self._get_ws_rows(component_ws, min_row=1)
                cols = next(component_data)
                component_data = list(component_data)
                component_df = pd.DataFrame(component_data, columns=cols)
                new_column_name = {
                    item[TERM_LABEL]: key
                    for key, item in self.schemas[sheetname].items()
                }
                # The rows link to the study row by the batch's study ID, which
                # is the Sapio project ID only for the profile's first batch
                component_df['Project ID'] = study_id
                component_df = component_df.loc[
                    :, ~component_df.columns.str.contains('^Unnamed')
                ]
                component_df = component_df.astype(object).fillna('')

                # The lookup columns might show a prompt instead of a value when the
                # `submitter_sample_reference` field is missing a value or it is unknown
                # If this occurs, the value is treated as blank and the prompt text
                # is never saved as the metadata for the sample.
                # (Manifests downloaded while the BioSample accession was the key
                # showed the prompts about the BioSample accession)
                component_df = component_df.replace(
                    [
                        MESSAGES['lookup_missing_biosample_accession'],
                        MESSAGES['lookup_unknown_biosample_accession'],
                        MESSAGES['lookup_missing_submitter_sample_reference'],
                        MESSAGES['lookup_unknown_submitter_sample_reference'],
                    ],
                    '',
                )
                self.data[sheetname] = component_df
                self.new_data[sheetname] = component_df.rename(columns=new_column_name)

            # Rows for samples already submitted to the LIMS can be uploaded
            # again to update their details in the LIMS. Each row is matched
            # to its LIMS sample by `Sample ID` but, the `Submitter Sample Reference`
            # that marked the sample as submitted must not change
            sample_df = self.new_data.get('sample')
            if sample_df is not None and {SAMPLE_ID, SUBMITTER_SAMPLE_REFERENCE} <= set(
                sample_df.columns
            ):
                schemas = Schemas().get_schema(
                    schema_name=self.schema_name, target_id=self.checklist_id
                )
                submitted_references = get_submitted_sample_references(
                    sapio_project_id, schemas
                )
                changed_references = sorted(
                    str(sample_id)
                    for sample_id, reference in zip(
                        sample_df[SAMPLE_ID], sample_df[SUBMITTER_SAMPLE_REFERENCE]
                    )
                    if str(sample_id) in submitted_references
                    and str(reference).strip() != submitted_references[str(sample_id)]
                )
                if changed_references:
                    notify_schema_status(
                        data={'profile_id': self.profile_id},
                        msg=MESSAGES['submitter_sample_reference_changed'].format(
                            sample_ids=', '.join(changed_references)
                        ),
                        action='error',
                        html_id=self.info_html_id,
                        checklist_id=self.checklist_id,
                    )
                    return False

                # Each batch has its LIMS manifest so, its rows must be
                # the batch's samples
                batch_sample_ids = {
                    str(record.get(SAMPLE_ID))
                    for record in get_lims_adapter().get_batch_samples(
                        profile, batch['batch_id'], schemas
                    )
                }
                samples_not_in_batch = sorted(
                    str(sample_id)
                    for sample_id in sample_df[SAMPLE_ID]
                    if str(sample_id).strip() and str(sample_id) not in batch_sample_ids
                )
                if samples_not_in_batch:
                    notify_schema_status(
                        data={'profile_id': self.profile_id},
                        msg=MESSAGES['samples_not_in_batch'].format(
                            study_id=study_id,
                            sample_ids=', '.join(samples_not_in_batch),
                        ),
                        action='error',
                        html_id=self.info_html_id,
                        checklist_id=self.checklist_id,
                    )
                    return False
            '''
            if "index" in workbook.sheetnames:
                index_ws = workbook["index"]
                index_data = self._get_ws_rows(index_ws, min_row=1)
                cols = next(index_data)
                index_data = list(index_data)
                index_df = pd.DataFrame(index_data,columns=cols)
                new_column_name = {
                    item[TERM_LABEL]: key
                    for key, item in self.schemas["index"].items()
                }
                index_df["Project ID"]= profile[PROFILE_SAPIO_PROJECT_ID] if PROFILE_SAPIO_PROJECT_ID in profile else ""
                index_df = index_df.astype(object).fillna("")
                self.data["index"] = index_df
                self.new_data["index"] = index_df.rename(columns=new_column_name)
            '''
        return True

    def _get_ws_rows(self, worksheet, min_row=1):
        for row in worksheet.iter_rows(min_row=min_row, values_only=True):
            yield row
