MESSAGES = {
    'all_samples_submitted': (
        'All of the samples requested for this profile have already been submitted '
        'so, a blank manifest cannot be downloaded. If you would like to submit '
        "more samples, choose <strong>Add more samples</strong> from the profile's options."
    ),
    'all_samples_uploaded': (
        'All of the samples registered in this batch have already been uploaded '
        'so, a blank manifest cannot be downloaded. If you would like to upload '
        "more samples, choose <strong>Add more samples</strong> from the profile's options."
    ),
    'batch_locked': (
        '{submitted_sample_count} of the {total_sample_count} samples in this batch '
        'have already been submitted so, the batch can no longer be changed. '
        "To register more samples, choose <strong>Add more samples</strong> from the profile's options."
    ),
    'batch_count_below_uploaded': (
        '{uploaded_sample_count} samples have already been uploaded for this batch so, '
        'the number of samples cannot be set lower than {uploaded_sample_count}. '
        'Delete the samples that are no longer needed from the <strong>Samples</strong> page first.'
    ),
    'batch_count_below_linked': (
        '{linked_sample_count} BioSamples have already been linked to this batch so, '
        'the number of samples cannot be set lower than {linked_sample_count}. '
        'Unlink the BioSamples that are no longer needed with <strong>Link existing samples</strong> '
        "from the profile's options first."
    ),
    'batch_not_found': 'The sample batch could not be found on this profile. Please refresh the page and try again.',
    'batch_samples_source_locked': (
        'Samples have already been uploaded or linked for this batch so, whether its '
        'samples are already registered with ENA can no longer be changed.'
    ),
    'batch_saved_but_lims_failed': (
        'The samples could not be registered in Sapio so, the change was not saved. '
        'Please try again or contact the COPO team.'
    ),
    'biosample_already_linked': 'BioSample <strong>{accession}</strong> is already linked to this batch.',
    'biosample_lookup_failed': (
        'ENA could not be reached to look up BioSample <strong>{accession}</strong>. '
        'Please try again later.'
    ),
    'biosample_not_found': (
        'BioSample <strong>{accession}</strong> was not found in ENA. Only public BioSamples '
        'can be linked. Please check the accession.'
    ),
    'copo_sample_not_available': (
        'One or more of the chosen samples could not be found or have no BioSample '
        'accession. Please refresh the list and try again.'
    ),
    'customer_not_authorised_to_join': (
        "Customer with email '{email}' is not authorised to join the profile."
    ),
    'first_batch_required': (
        'Please register the first batch of samples to create the profile.'
    ),
    'existing_samples_batch_no_upload': (
        'The samples of this batch are already registered with ENA so, they are linked '
        'to the batch rather than uploaded. Please choose <strong>Link existing samples</strong> '
        "from the profile's options."
    ),
    'incorrect_project_id': 'Incorrect project ID: {study_id}',
    'invalid_biosample_accession': (
        '<strong>{accession}</strong> is not a BioSample accession. '
        'A BioSample accession looks like SAMEA1234567, SAMN12345678 or SAMD00012345.'
    ),
    'invalid_batch_sample_count': (
        "Number of samples must be a whole number of 1 or more, got '{sample_count}'."
    ),
    'missing_batch_field': 'Please fill in <strong>{field}</strong>.',
    'edp_manager_required_for_profile': (
        'Only EDP managers can create EDP profiles. Please contact the EDP project manager (PM).'
    ),
    'edp_manager_required_for_samples': (
        'Only EDP managers can register or change samples. Please contact the EDP project manager (PM).'
    ),
    'invalid_batch_pip': "<strong>JIRA PIP</strong> must be in the format PIP-1234, got '{pip}'.",
    'invalid_worksheet_in_manifest': 'Invalid worksheet found in the manifest: {sheet_name}',
    # Shown in the manifest's lookup columns (Excel formula text: no double quotes, max 255 characters)
    'lookup_missing_biosample_accession': (
        'Select a BioSample accession in this row to fill in this value'
    ),
    'lookup_unknown_biosample_accession': (
        'BioSample accession not found. Select one from the dropdown menu'
    ),
    'lookup_missing_submitter_sample_reference': (
        'Select a Submitter Sample Reference in this row to fill in this value'
    ),
    'submitter_sample_reference_description': (
        'Select a sample from the dropdown menu. Its taxon ID, scientific name and BioSample '
        'accession are then filled in. A sample can be selected in several rows. The samples '
        'are described in the sample_metadata worksheet.'
    ),
    'submitter_sample_reference_not_listed': (
        'Please select a sample from the dropdown menu. The samples that can be '
        'selected are listed in the sample_metadata worksheet.'
    ),
    'lookup_unknown_submitter_sample_reference': (
        'Submitter Sample Reference not found. Select one from the dropdown menu'
    ),
    'missing_project_id': 'Missing project ID in the manifest!',
    'missing_sapio_project': (
        'This profile has no Sapio project associated with it. '
        'Save the profile again to retry the project synchronisation to Sapio.'
    ),
    'missing_value_user_email': (
        'Sheet <strong>sample</strong>: Missing response to <strong>Email address</strong> requirement.'
    ),
    'missing_value_health_safety': (
        'Sheet <strong>sample</strong>: Missing response to <strong>Health and Safety</strong> risk.'
    ),
    'missing_value_sample_return': (
        'Sheet <strong>sample</strong>: Missing response to <strong>Sample return</strong> requirement.'
    ),
    'linked_samples_locked': (
        'Samples of this batch have already been submitted to the LIMS so, '
        'its linked BioSamples can no longer be changed.'
    ),
    'no_lims_configured': 'No LIMS configured; nothing submitted.',
    'no_linked_samples': (
        'No BioSamples have been linked to this batch yet. Please choose '
        "<strong>Link existing samples</strong> from the profile's options to link "
        "the batch's BioSamples. Then, return to this page to download its LIMS manifest."
    ),
    'no_samples_submitted': (
        'No samples have been submitted for this profile yet.\n\n'
        'Please upload and submit samples first using the <strong>Samples</strong> '
        'button for this profile on the <strong>Work profiles</strong> page or '
        "click the <i class='material-symbols-outlined icon pcomponent-material-icon olive no-click'>labs</i> "
        'icon in the top navigation bar. Then, return to this page to download or upload a LIMS manifest.'
    ),
    'not_existing_samples_batch': (
        'BioSamples can only be linked to a batch of samples that are already registered with ENA.'
    ),
    'not_edp_profile': 'Profile {profile_title} is not an Earlham Data Profile (EDP) profile.',
    'profile_email_not_sent': (
        'An email address was not set up on this server so, an email was not sent about the created profile to:<br>'
        '{emails}'
    ),
    'profile_not_found': 'Profile <strong>{profile_title}</strong> (with ID: {profile_id}) not found.',
    'profile_owner_cannot_join': 'Profile owner cannot join the profile.',
    'profile_share_failed': (
        'Profile has been saved but, it could not be shared to the following email addresses:<br>'
        '{emails}'
        'Please check the email addresses or contact the COPO team.'
    ),
    'samples_not_in_batch': (
        'The following samples do not belong to the batch of samples that this '
        'manifest (with project ID {study_id}) is for: {sample_ids}. Please download '
        "the batch's blank manifest again and use it."
    ),
    'sapio_create_failed': (
        'The project could not be created in Sapio so, the profile was not saved. '
        'Please try again or contact the COPO team.'
    ),
    'sapio_create_cleanup_failed': (
        'The project could not be created in Sapio so, the profile was not saved. '
        'Sapio project {project_id} was partly created and could not be removed. '
        'Please contact the COPO team to remove it before trying again.'
    ),
    'sapio_department_not_found': "The department '{department}' is not found in Sapio.",
    'sapio_duplicate_sample_ids': (
        'Profile has been saved but, the sample creation in Sapio failed '
        'because the generated sample ID(s) already exist.\n'
        'Please contact the COPO team to check the Sapio sample ID counter.'
    ),
    'sapio_manifest_samples_skipped': (
        'EDP data was submitted to Sapio project {project_id} but the '
        'following sample IDs were not found in the project and were skipped: '
        '{sample_ids}'
    ),
    'sapio_manifest_submission_failed': (
        'Failed to submit manifest and attach its data to project {project_id} in Sapio: {error}'
    ),
    'sapio_manifest_submitted': 'EDP data submitted to Sapio project {project_id} successfully.',
    'sapio_project_delete_failed': (
        'Profile has been deleted but it failed to be removed from Sapio.'
    ),
    'sapio_project_not_found': 'Sapio project {project_id} not found.',
    'sapio_project_update_failed': 'Profile has been saved but it failed to be updated in Sapio.',
    'sapio_project_upgrade_failed': 'Sapio project {project_id} could not be upgraded: {error}',
    'sapio_sample_batch_failure': 'The sample batches could not be loaded from Sapio.',
    'sapio_sample_delete_failed': 'Failed to delete samples from project in Sapio. Please contact the COPO team.',
    'sapio_sample_missing_plate_assignment': 'Not all samples have been assigned to a plate in Sapio. Please contact the COPO team',
    'sapio_update_failed_not_saved': (
        'The project could not be updated in Sapio so, the changes to the profile were not saved. '
        'Please try again or contact the COPO team.'
    ),
    'select_sample_batch': 'Please choose the batch of samples that the manifest is for.',
    'submission_not_found': (
        'No submission is found for the profile <strong>{profile_title}</strong> (with ID: {profile_id}) '
        ' and study {study_id}.'
    ),
    'submitter_sample_reference_changed': (
        "The 'Submitter Sample Reference' field of a submitted sample cannot be changed. "
        "Please restore the original 'Submitter Sample Reference' value of these samples: {sample_ids}."
    ),
    'too_many_linked_samples': (
        'A batch of <strong>{no_of_samples}</strong> samples can have at most '
        '<strong>{no_of_samples}</strong> BioSamples linked to it and '
        '<strong>{linked_sample_count}</strong> are linked already so, only '
        '<strong>{samples_left_to_link}</strong> more can be linked.'
    ),
    'too_many_samples': (
        'The manifest has <strong>{new_sample_count}</strong> new samples but only '
        '<strong>{samples_left_to_upload}</strong> more samples can be uploaded for '
        'this batch.<br>'
        'Please remove the extra samples from the manifest, delete any '
        'pending samples that are no longer needed, update existing samples by using '
        "their sample names or choose <strong>Add more samples</strong> from the profile's options."
    ),
    'too_many_samples_to_submit': (
        'A batch of <strong>{requested_sample_count}</strong> samples has '
        '<strong>{submitted_sample_count}</strong> submitted so, only '
        '<strong>{samples_left_to_submit}</strong> more can be submitted.<br>'
        'Please deselect some samples, delete pending samples that are no longer '
        "needed or choose <strong>Add more samples</strong> from the profile's options."
    ),
    'user_not_authorised_to_join': 'User is not authorised to join the profile.',
}
