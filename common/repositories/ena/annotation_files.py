from common.repositories.ena.assembly_files import (
    has_valid_extension,
    to_html_list,
)
from common.repositories.ena.validation_messages import MESSAGES

# The file extensions accepted for each file type. The 'sequence_annotation' types are
# sent to ENA as the analysis XML's filetype, with or without gzip; ENA's Webin-CLI
# only accepts gzipped GFF3 for 'decoupled_annotation'.
SEQUENCE_ANNOTATION_FILE_TYPE_EXTS = {
    'gff': ['.gff', '.gff.gz'],
    'tab': ['.tab', '.tab.gz'],
    'fasta': ['.fasta', '.fasta.gz'],
    'bed': ['.bed', '.bed.gz'],
    'gff3': ['.gff3.gz'],
}


def get_file_type_extensions(file_types):
    '''Return the extensions accepted for any of the given file types, in order.'''
    return [
        ext
        for file_type in file_types
        for ext in SEQUENCE_ANNOTATION_FILE_TYPE_EXTS[file_type]
    ]


SEQUENCE_ANNOTATION_TYPES_MAP = {
    'sequence_annotation': {
        'num_form_file_rows': 3,
        'valid_file_extensions': get_file_type_extensions(
            ['gff', 'tab', 'fasta', 'bed']
        ),
        'valid_file_types': [
            ('gff', 'GFF'),
            ('tab', 'TAB'),
            ('fasta', 'FASTA'),
            ('bed', 'BED'),
        ],
    },
    'decoupled_annotation': {
        'num_form_file_rows': 1,
        'valid_file_extensions': get_file_type_extensions(['gff3']),
        'valid_file_types': [('gff3', 'GFF3')],
    },
}

SEQUENCE_ANNOTATION_TYPES = list(SEQUENCE_ANNOTATION_TYPES_MAP.keys())
PRIMARY_ID_FIELD_REGEX = r'^GCA_\d{9}\.\d+$'


def get_sequence_annotation_file_error(file_name, file_type=None):
    # Check a sequence annotation file's extension against its file type when one is given.
    file_name = str(file_name or '').strip()
    file_type = str(file_type or '').strip().lower()
    route_types = [
        value
        for value, _ in SEQUENCE_ANNOTATION_TYPES_MAP['sequence_annotation'][
            'valid_file_types'
        ]
    ]

    if not file_type:
        valid_exts = get_file_type_extensions(route_types)
        if has_valid_extension(file_name, valid_exts):
            return ''
        return MESSAGES['invalid_file_extension'].format(
            file_name=file_name, valid_exts=to_html_list(valid_exts)
        )

    if file_type not in route_types:
        return MESSAGES['unsupported_sequence_annotation_file_type'].format(
            file_type=file_type,
            file_name=file_name,
            valid_types=to_html_list(route_types),
        )

    valid_exts = SEQUENCE_ANNOTATION_FILE_TYPE_EXTS[file_type]
    if has_valid_extension(file_name, valid_exts):
        return ''
    return MESSAGES['file_type_extension_mismatch'].format(
        file_name=file_name, file_type=file_type, valid_exts=to_html_list(valid_exts)
    )


def get_annotation_id_from_alias(alias):
    '''Return the sequencing annotation ID which is the last part of an ENA alias.

    NB: Aliases are `<submission ID>:<study ID>:<annotation ID>`. Those registered before
    the submission ID was included are `<study ID>:<annotation ID>`.
    '''
    return alias.split(':')[-1]
