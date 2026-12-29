import os

ENA_READ_FILE_TYPES = (
    'fastq',
    'bam',
    'cram',
    'sff',
    'srf',
    'sra',
    'fasta',
    'tab',
    'OxfordNanopore_native',
    'PacBio_HDF5',
    'CompleteGenomics_native',
    'Helicos_native',
    'Illumina_native',
    'SOLiD_native',
    '454_native',
)

_ENA_READ_FILE_TYPES_BY_LOWER = {value.lower(): value for value in ENA_READ_FILE_TYPES}

READ_FILE_TYPE_EXTS = {
    'fastq': ['.fastq.gz', '.fq.gz', '.fastq.bz2', '.fq.bz2'],
    'bam': ['.bam'],
    'cram': ['.cram'],
    'OxfordNanopore_native': ['.tar.gz'],
}


def evaluate_read_file_type(file_name, declared_type=''):
    if isinstance(declared_type, str):
        canonical = _ENA_READ_FILE_TYPES_BY_LOWER.get(declared_type.strip().lower())
        if canonical:
            return canonical

    _, file_extension = os.path.splitext(file_name or '')
    if file_extension in ('.cram', '.bam'):
        return file_extension[1:]
    return 'fastq'
