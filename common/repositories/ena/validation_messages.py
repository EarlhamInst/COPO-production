MESSAGES = {
    'aspera_auth_failed': 'failed to authenticate',
    'aspera_upload_failed': 'Failed to upload files using Aspera',
    "biosampleAccession_validation_exception": (
        'Biosample Accession <strong>{biosampleAccession}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong> '
        'could not be validated due to an unexpected error. Please try again later or contact support if the issue persists.'
    ),
    'duplicate_file_error': "File <strong>{file_name}</strong> has been specified multiple times in the form. Each file should be unique.",
    'ena_account_check_failed': (
        'The ENA Webin account that registered <strong>{accession}</strong> could not be verified so, '
        'nothing was sent to ENA. Please try again later.'
    ),
    'ena_account_login_missing': (
        'This was registered at ENA from the Webin account <strong>{webin_user}</strong> so, only that '
        'account can submit to it but, COPO does not have a login for it any more. Nothing was sent to ENA. '
        'Please ask the owner of the account to save it again under <strong>Submission repository '
        'credentials</strong> on their user information page then, try again.'
    ),
    'form_validation_error': "Some information is missing or incorrect. Please check the top of the form for a summary of errors.",
    'invalid_column_value_with_list': (
        'Invalid value <strong>{invalid_value}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong>.<br>'
        '<details><summary>Expected values</summary>{valid_values}</details>'
    ),
    'invalid_column_value_generic': (
        'Invalid value <strong>{invalid_value}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong>.<br>'
        'Expected {expected_value}'
    ),
    'invalid_column_value_regex': (
        'Invalid value <strong>{invalid_value}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong>.<br>'
        'Expected: {field_description}<details><summary>regex pattern</summary>{regex_pattern}</details>'
    ),
    'invalid_column_value_ontology': (
        'Invalid value <strong>{invalid_value}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong>.<br>'
        'Expected value from ontology <strong><a href="{ontology_link}" target="_blank">{ontology_name}</a></strong>'
    ),
    'invalid_compressed_file': '<strong>{file_name}</strong> is not a valid {file_extension} compressed file',
    'invalid_file_extension': (
        'Invalid file <strong>{file_name}</strong>.<br>'
        '<details><summary>Expected file extensions</summary>{valid_exts}</details>'
    ),
    'ontology_lookup_unavailable': (
        'The values in column <strong>{column_name}</strong> could not be checked against ontology '
        '<strong>{ontology_name}</strong> because the Ontology Lookup Service (OLS) could not be reached. '
        'Please try uploading the manifest again later.'
    ),
    'mismatched_value': (
        'Invalid value <strong>{invalid_value}</strong> in column <strong>{column_name}</strong> at row <strong>{row}</strong>.<br>'
        'It does not match with the Taxon ID of your biosample <strong>{biosampleAccession}</strong>'
    ),
    'missing_annotation_file': (
        'Annotation file <strong>{file_name}</strong> could not be found for submission. '
        'Please upload it to COPO and try again.'
    ),
    'missing_assembly_file': (
        'Assembly file <strong>{file_name}</strong> could not be found for submission. '
        'Please upload it to COPO and try again.'
    ),
    'missing_value': 'Missing data detected in column <strong>{column_name}</strong> at row <strong>{row}</strong>.',
    'file_type_extension_mismatch': (
        'File <strong>{file_name}</strong> does not match its file type <strong>{file_type}</strong>.<br>'
        '<details><summary>Expected file extensions for {file_type}</summary>{valid_exts}</details>'
    ),
    'unsupported_sequence_annotation_file_type': (
        'Sequence annotation file type <strong>{file_type}</strong> of file <strong>{file_name}</strong> is not accepted by ENA.<br>'
        '<details><summary>Accepted file types</summary>{valid_types}</details>'
    ),
    'unsupported_assembly_file_type': (
        'Assembly file type <strong>{file_type}</strong> of file <strong>{file_name}</strong> is not accepted by ENA.<br>'
        '<details><summary>Accepted file types</summary>{valid_types}</details>'
    ),
    # Shown when a taxon has a scientific name that is not a valid binomial (genus + species).
    'validation_msg_invalid_binomial_name': (
        'For the TAXON_ID,  <strong>{taxon_id}</strong>, the scientific name, <strong>{scientific_name}</strong>, is not a valid binomial name. '
        "Please contact <a href='mailto:ena-asg@ebi.ac.uk'>ena-asg@ebi.ac.uk</a> or "
        "<a href='mailto:ena-dtol@ebi.ac.uk'>ena-dtol@ebi.ac.uk</a> or "
        "<a href='mailto:ena-bge@ebi.ac.uk'>ena-bge@ebi.ac.uk</a> to request assistance for this taxonomy."
    ),
    # Shown when ENA marks the taxon as not submittable (e.g. environmental samples, metagenomes).
    'validation_msg_not_submittable_taxon': (
        "TAXON_ID <strong>{taxon_id}</strong> is not 'submittable' to ENA. Please see "
        "<a href='https://ena-docs.readthedocs.io/en/latest/faq/taxonomy_requests.html#creating-taxon-requests'>here</a> "
        "and contact <a href='mailto:ena-asg@ebi.ac.uk'>ena-asg@ebi.ac.uk</a> or "
        "<a href='mailto:ena-dtol@ebi.ac.uk'>ena-dtol@ebi.ac.uk</a> or "
        "<a href='mailto:ena-bge@ebi.ac.uk'>ena-bge@ebi.ac.uk</a> to request an "
        'informal placeholder species name. Please also refer to the ASG/DTOL/ERGA SOP.'
    ),
    'validation_msg_webin_login_unavailable': (
        "The submitter's Webin login could not be read so, nothing was sent to ENA. "
        'Please save it again under <strong>Submission repository credentials</strong> on the user '
        'information page then, try again.'
    ),
}
