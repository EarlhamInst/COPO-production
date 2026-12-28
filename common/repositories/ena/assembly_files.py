import hashlib

from common.repositories.ena.validation_messages import MESSAGES
from common.utils.helpers import FILE_SIGNATURE_LENGTH

# ENA rejects an assembly whose name is longer than this
ENA_ASSEMBLY_NAME_MAX_LENGTH = 50

VALID_CHROMOSOME_FILE_EXTS = ['.gz']
VALID_FASTA_FILE_EXTS = ['.fasta.gz', '.fas.gz', '.fsa.gz', '.fna.gz', '.fa.gz']

# AGP is no longer accepted by ENA, so it is not listed
ASSEMBLY_FIELD_EXT_MAP = {
    'fasta': VALID_FASTA_FILE_EXTS,
    'flatfile': ['.gz'],
    'chromosome_list': VALID_CHROMOSOME_FILE_EXTS,
    'unlocalised_list': VALID_CHROMOSOME_FILE_EXTS,
}
ASSEMBLY_FILE_FIELDS = list(ASSEMBLY_FIELD_EXT_MAP.keys())


def has_valid_extension(file_name, valid_exts):
    return any(str(file_name).endswith(ext) for ext in valid_exts)


def to_html_list(values):
    return '<ul>' + ''.join(f'<li>{v}</li>' for v in values) + '</ul>'


def read_file_header(file_path, n=FILE_SIGNATURE_LENGTH):
    try:
        with open(file_path, 'rb') as f:
            return f.read(n)
    except OSError:
        return b''


def get_assembly_file_error(file_type, file_name):
    '''Check an assembly file's type and extension.

    file_type is the ENA manifest field, e.g. FASTA or CHROMOSOME_LIST
    (case-insensitive). Returns an HTML error message, or '' if the file is valid.
    '''
    file_type = str(file_type or '').strip()
    file_name = str(file_name or '').strip()
    valid_exts = ASSEMBLY_FIELD_EXT_MAP.get(file_type.lower())

    if valid_exts is None:
        return MESSAGES['unsupported_assembly_file_type'].format(
            file_type=file_type,
            file_name=file_name,
            valid_types=to_html_list(f.upper() for f in ASSEMBLY_FILE_FIELDS),
        )

    if not has_valid_extension(file_name, valid_exts):
        return MESSAGES['invalid_file_extension'].format(
            file_name=file_name, valid_exts=to_html_list(valid_exts)
        )

    return ''


def get_ena_assembly_name(study_id, assembly_id, name, submission_id):
    # Return a unique assembly name to submit to ENA
    full_name = f'{study_id}_{assembly_id}_{name}'
    code = hashlib.sha256(f'{submission_id}:{full_name}'.encode()).hexdigest()[:8]
    kept_length = ENA_ASSEMBLY_NAME_MAX_LENGTH - len(code) - 1
    return f'{full_name[:kept_length].rstrip(" _")}_{code}'
