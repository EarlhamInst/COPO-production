import os
import re

import pypdf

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


# function does a pdf file test
def is_pdf_file(file_name):
    with open(file_name, 'rb') as file_obj:
        try:
            pypdf.PdfReader(file_obj)
        except Exception:
            return False
    return True


def is_fastq_file(file_name):
    with open(file_name, 'r') as f:
        second_line_length = 0
        for k in range(0, 4):
            li = f.readline().strip()

            if k == 0:
                if not li.startswith('@'):
                    # if first line don't start with @ can't be fastq
                    return False
            elif k == 1:
                if not re.match('^(A|G|T|C|N|-)+$', li):
                    # return false if not only AGTC is present in data string
                    print('illegal character in line: ' + li)
                    return False
                else:
                    # store length of string
                    second_line_length = len(li)
            elif k == 2:
                if not li.startswith('+'):
                    # check third line starts with +
                    return False
            else:
                if len(li) != second_line_length:
                    print('line lengths not equal' + li)
                    # if length of 2nd and 4th lines is not equal, return false
                    return False

        return True


def is_sam_file(file_name):
    # get the first line of the file and compare to regex
    with open(file_name, 'r') as f:
        li = f.readline().strip()
        regex1 = "^@[A-Za-z][A-Za-z](\t[A-Za-z][A-Za-z0-9]:[ -~]+)+$"
        regex2 = "^@CO\t.*"
        return re.match(regex1, li) is not None or re.match(regex2, li) is not None


def is_cram_file(file_name):
    pass


def is_gzipped(file_name):
    # try opening the file in gzip and reading the first few chars
    # if this produces an IOError, it probably isn't gzipped
    import gzip

    try:
        f = gzip.open(file_name, 'rb')
        r = f.read(5)
        return True
    except IOError as inst:
        return False
    finally:
        f.close()


def filesize_to_string(f_size):
    import math

    KB = math.pow(10, 3)
    MB = math.pow(10, 6)
    GB = math.pow(10, 9)
    TB = math.pow(10, 12)

    if 0 <= f_size < KB:
        out = "%.2f" % f_size + ' B'
    elif KB <= f_size < MB:
        out = "%.2f" % (f_size / KB) + " KB"
    elif MB <= f_size < GB:
        out = "%.2f" % (f_size / MB) + " MB"
    elif GB <= f_size < TB:
        out = "%.2f" % (f_size / GB) + " GB"
    else:
        out = "%.2f" % (f_size / TB) + " TB"
    return out


def evaluate_read_file_type(file_name, declared_type=''):
    if isinstance(declared_type, str):
        canonical = _ENA_READ_FILE_TYPES_BY_LOWER.get(declared_type.strip().lower())
        if canonical:
            return canonical

    _, file_extension = os.path.splitext(file_name or '')
    if file_extension in ('.cram', '.bam'):
        return file_extension[1:]
    return 'fastq'


# -- Deprecated: kept for reference, not used --
'''
def is_bam_file(file_name):
    # try opening the file with pysam. If this causes an exception, its not a bam file
    try:
        with pysam.AlignmentFile(file_name, "rb") as samfile:
            return True
    except(Exception) as inst:
        return False
'''
