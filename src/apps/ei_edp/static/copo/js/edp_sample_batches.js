// Registering batches of samples under EDP profiles.
//
// Each batch has its own number of samples, sample type, container type,
// library type (which is only asked for pre-made libraries) and Jira PIP
// (which is only shown in COPO and its LIMS manifest). A new EDP profile
// is only saved along with its first batch: the profile form's 'Save' button
// becomes 'Next', which opens the batch dialogue and the sample batch is saved with the
// profile.
// Additional batches of samples are added from the profile's options menu where
// batches can also be changed until any of their samples have been submitted.
//
// A batch's samples are either new (uploaded and submitted to ENA in COPO) or
// already registered with ENA. The BioSamples of a batch of existing samples
// are linked to it with 'Link existing samples' from the profile's options
// menu: picked from COPO samples (this profile's first, then the user's other
// profiles) or entered as accessions that are looked up in ENA.

const EDP_PROFILE_TYPE = 'ei_edp';
const SAMPLE_BATCH_OPTIONS_URL = '/copo/ei_edp/sample_batch_options/';
const BATCH_FIELD_NAMES = [
  'no_of_samples',
  'sample_type',
  'container_type',
  'library_type',
  'related_pip',
  'samples_source',
];
const SAMPLES_SOURCE_EXISTING = 'existing';
const INTEGER_REGEX = /^\d+$/;
let component = $('#nav_component_name').val() || 'profile';

function getSampleBatchesURL(profileId) {
  return `/copo/ei_edp/${profileId}/sample_batches`;
}

function getLinkedSamplesURL(profileId) {
  return `/copo/ei_edp/${profileId}/linked_samples`;
}

function isNewEdpProfileForm(formJSON, dialogRef) {
  if (formJSON.component_name !== 'profile' || formJSON.target_id) {
    return false;
  }

  if (!component) {
    console.error('Component name is not set');
  }

  const profileType = dialogRef
    .getModalBody()
    .find(`[id="copo.${component}.type"]`)
    .val();
  return String(profileType || '').toLowerCase().trim() === EDP_PROFILE_TYPE;
}

function isPremadeLibrary(sampleType, options) {
  const premadeSampleTypes = options.premade_library_sample_types.map((type) => type.toLowerCase());
  return premadeSampleTypes.includes(String(sampleType || '').toLowerCase().trim());
}

function buildFieldLabel(name, options) {
  const field = options.fields[name];
  return form_label_ctrl({
    id: `batch_${name}`,
    label: field.label,
    required: field.required,
    help_tip: field.help_tip,
  });
}

function buildSelectControl(name, options, optionValues) {
  const placeholder = options.fields[name].placeholder || 'Select an option';
  const $select = $('<select/>', { class: 'form-control', name: name, id: `batch_${name}` });
  $select.append($('<option/>', { value: '', text: placeholder }));
  optionValues.forEach((option) => {
    $select.append($('<option/>', { value: option.value, text: option.label }));
  });
  return $('<div/>', { class: `form-group batch-field-${name}` })
    .append(buildFieldLabel(name, options))
    .append($select);
}

function buildBatchForm(options) {
  const $form = $('<form/>', { class: 'sample-batch-form', novalidate: true });

  $form.append(
    $('<div/>', { class: 'form-group batch-field-no_of_samples' })
      .append(buildFieldLabel('no_of_samples', options))
      .append(
        $('<input/>', {
          type: 'number',
          min: 1,
          step: 1,
          class: 'form-control',
          name: 'no_of_samples',
          id: 'batch_no_of_samples',
        })
      )
  );
  $form.append(
    buildSelectControl('sample_type', options, options.sample_type_options)
  );
  $form.append(
    buildSelectControl(
      'container_type',
      options,
      options.container_type_options
    )
  );
  $form.append(
    buildSelectControl('library_type', options, options.library_type_options)
  );
  $form.append(
    $('<div/>', { class: 'form-group batch-field-related_pip' })
      .append(buildFieldLabel('related_pip', options))
      .append(
        $('<input/>', {
          type: 'text',
          class: 'form-control',
          name: 'related_pip',
          id: 'batch_related_pip',
          placeholder: options.fields.related_pip.placeholder,
        })
      )
  );
  // Sample batches are considered as new unless the user indicates otherwise by the
  // `Are the samples already registered with ENA?` field.
  const $samplesSource = $('<select/>', {
    class: 'form-control',
    name: 'samples_source',
    id: 'batch_samples_source',
  });
  options.samples_source_options.forEach((option) => {
    $samplesSource.append(
      $('<option/>', { value: option.value, text: option.label })
    );
  });
  $form.append(
    $('<div/>', { class: 'form-group batch-field-samples_source' })
      .append(buildFieldLabel('samples_source', options))
      .append($samplesSource)
  );
  // Show the help tips on hover, as the profile form does
  $form.find('.copo-tooltip').popup();

  // The library type only applies to pre-made libraries so, it is hidden otherwise
  const toggleLibraryType = () => {
    const sampleType = $form.find('[name="sample_type"]').val();
    $form
      .find('.batch-field-library_type')
      .toggle(isPremadeLibrary(sampleType, options));
  };
  $form.on('change', '[name="sample_type"]', toggleLibraryType);
  $form.data('toggleLibraryType', toggleLibraryType);
  $form.data('options', options);
  toggleLibraryType();

  return $form;
}

function setBatchFormValues($form, batch) {
  const options = $form.data('options');

  BATCH_FIELD_NAMES.forEach((name) => {
    let value = batch ? batch[name] : '';
    if (name === 'container_type' && value) {
      // Match the option values whatever their case
      const $option = $form
        .find('[name="container_type"] option')
        .filter((_, option) => option.value.toLowerCase() === String(value).toLowerCase());
      value = $option.length ? $option.val() : value;
    }
    if (name === 'samples_source' && !value) {
      value = options.fields.samples_source.default_value || 'new';
    }
    $form.find(`[name="${name}"]`).val(value === undefined || value === null ? '' : value);
  });
  // Linked BioSamples would be left out if the batch became one of new samples
  $form
    .find('[name="samples_source"]')
    .prop('disabled', Boolean(batch && batch.linked_sample_count));
  $form.data('toggleLibraryType')();
}

function getBatchFormValues($form, options) {
  const fields = {};
  BATCH_FIELD_NAMES.forEach((name) => {
    fields[name] = String($form.find(`[name="${name}"]`).val() || '').trim();
  });
  fields.related_pip = fields.related_pip.toUpperCase();
  fields.samples_source =
    fields.samples_source || options.fields.samples_source.default_value;
  if (!isPremadeLibrary(fields.sample_type, options)) {
    fields.library_type = '';
  }
  return fields;
}

function checkBatchFormValues(fields, options) {
  // The server checks these again; this only saves a round trip
  const schema = options.fields;
  const errors = [];
  const missing = (name) =>
    schema[name].error_message || `Please fill in '${schema[name].label}'`;

  if (
    !INTEGER_REGEX.test(fields.no_of_samples) ||
    parseInt(fields.no_of_samples, 10) < 1
  ) {
    errors.push(boldQuotedText(missing('no_of_samples')));
  }

  ['sample_type', 'container_type'].forEach((name) => {
    if (!fields[name]) {
      errors.push(boldQuotedText(missing(name)));
    }
  });

  if (isPremadeLibrary(fields.sample_type, options) && !fields.library_type) {
    errors.push(boldQuotedText(missing('library_type')));
  }

  if (!fields.related_pip) {
    errors.push(
      boldQuotedText(`Please fill in '${schema.related_pip.label}'`)
    );
  } else if (
    schema.related_pip.regex &&
    !new RegExp(schema.related_pip.regex).test(fields.related_pip)
  ) {
    const errorMessage =
      schema.related_pip.error_message ||
      `'${schema.related_pip.label}' is in an invalid format`;;
    errors.push(boldQuotedText(errorMessage));
  }
  return errors;
}

function showBatchDialogMessage(dialogRef, message, status) {
  const $message = dialogRef.getModalBody().find('.sample-batch-message');
  if (!message) {
    $message.empty().hide();
    return;
  }
  const alertClass = { success: 'alert-success', warning: 'alert-warning' }[status] || 'alert-danger';
  $message.html($('<div/>', { class: `alert ${alertClass}`, role: 'alert' }).html(message)).show();
}

function getResponseMessage(xhr, fallback) {
  return (xhr && xhr.responseJSON && xhr.responseJSON.message) || fallback;
}

// --- A new EDP profile: its first batch is registered before it is saved ---

function readHiddenBatchFields($profileForm) {
  const batch = {};
  BATCH_FIELD_NAMES.forEach((name) => {
    batch[name] =
      $profileForm.find(`[id="copo.${component}.${name}"]`).val() || '';
  });
  return batch;
}

function writeHiddenBatchFields($profileForm, fields) {
  // The profile form saves every input by its ID so, the batch is
  // saved with the profile and moved into its first batch on the server
  BATCH_FIELD_NAMES.forEach((name) => {
    let $input = $profileForm.find(`[id="copo.${component}.${name}"]`);
    if (!$input.length) {
      $input = $('<input/>', {
        type: 'hidden',
        id: `copo.${component}.${name}`,
      });
      $profileForm.append($input);
    }
    $input.val(fields[name]);
  });
}

function openFirstBatchDialog(profileDialogRef, proceed) {
  const $profileForm = profileDialogRef.getModalBody().find('form');

  $.getJSON(SAMPLE_BATCH_OPTIONS_URL)
    .done(function (options) {
      const $batchForm = buildBatchForm(options);
      const previousBatch = readHiddenBatchFields($profileForm);
      setBatchFormValues(
        $batchForm,
        previousBatch.no_of_samples ? previousBatch : null,
        
      );

      const $content = $('<div/>')
        .append(
          $('<p/>', { class: 'alert alert-info' })
          .text(
            'Register the first batch of samples for this profile. ' +
            'The profile is created along with the samples. ' +
            "More samples can be added later from the profile's options."
          )
        )
        .append($('<div/>', { class: 'sample-batch-message' }).hide())
        .append($batchForm);

      BootstrapDialog.show({
        title: 'Register samples',
        message: $content,
        cssClass: 'copo-modal1 form-modal',
        closable: false,
        buttons: [
          {
            id: 'btnBack',
            label: '<i class="fa fa-arrow-left"></i> Back',
            cssClass: 'tiny ui basic button',
            action: function (dialogRef) {
              // Keep what was entered in case the user comes back
              writeHiddenBatchFields(
                $profileForm,
                getBatchFormValues($batchForm, options)
              );
              dialogRef.close();
            },
          },
          {
            id: 'btnSaveFirstBatch',
            label:
              '<i class="copo-components-icons glyphicon glyphicon-save"></i> Save',
            cssClass: 'tiny ui basic primary button',
            action: function (dialogRef) {
              const fields = getBatchFormValues($batchForm, options);
              const errors = checkBatchFormValues(fields, options);
              if (errors.length) {
                showBatchDialogMessage(dialogRef, errors.join('<br>'), 'error');
                return;
              }
              writeHiddenBatchFields($profileForm, fields);
              dialogRef.close();
              // Any error (e.g. Sapio failing) is shown on the profile
              // form, which stays open with what was entered
              proceed();
            },
          },
        ],
      });
    })
    .fail(function (xhr) {
      BootstrapDialog.alert(
        getResponseMessage(xhr, 'The sample types could not be loaded. Please try again.')
      );
    });
}

// The profile form's 'Save' button reads 'Next' for a new EDP profile.
// Bound to the document rather than 'body' because this script runs in the
// page's <head> before 'body' exists; the
// `event` is triggered on 'body' and goes up to the document.
$(document).on('postformload', function (event) {
  if (event.formJSON && event.dialogRef && isNewEdpProfileForm(event.formJSON, event.dialogRef)) {
    event.dialogRef
      .getButton('btnFormSave')
      .html('Next <i class="fa fa-arrow-right"></i>');
  }
});

addFormSaveInterceptor(function (formJSON, dialogRef, proceed) {
  if (!isNewEdpProfileForm(formJSON, dialogRef)) {
    return false;
  }
  openFirstBatchDialog(dialogRef, proceed);
  return true;
});

// --- An existing EDP profile: adding and changing batches ---

function buildBatchesTable(batches, options, onEdit) {
  const $table = $('<table/>', { class: 'table table-condensed sample-batches-table' });
  const $headRow = $('<tr/>');
  [
    '#',
    options.fields.no_of_samples.label,
    options.fields.sample_type.label,
    options.fields.container_type.label,
    options.fields.library_type.label,
    options.fields.related_pip.label,
    'Samples',
    'Registered',
    '',
  ].forEach((heading) => $headRow.append($('<th/>').text(heading)));
  $table.append($('<thead/>').append($headRow));

  const $body = $('<tbody/>');
  batches.forEach((batch, index) => {
    const $row = $('<tr/>');
    $row.append($('<td/>').text(index + 1));
    $row.append($('<td/>').text(batch.no_of_samples));
    $row.append($('<td/>').text(batch.sample_type));
    $row.append($('<td/>').text(batch.container_type));
    $row.append($('<td/>').text(batch.library_type || '-'));
    $row.append($('<td/>').text(batch.related_pip || '-'));
    $row.append(
      $('<td/>').text(
        batch.samples_source === SAMPLES_SOURCE_EXISTING
          ? `Already registered (${batch.linked_sample_count} linked)`
          : 'New'
      )
    );
    $row.append($('<td/>').text(batch.date_created));

    const $action = $('<td/>');
    if (batch.locked) {
      $action.append(
        $('<span/>', {
          class: 'text-muted',
          title: `${batch.submitted_sample_count} of the samples in this batch have been submitted`,
        }).html('<i class="fa fa-lock"></i> Submitted')
      );
    } else {
      $action.append(
        $('<button/>', { type: 'button', class: 'tiny ui basic button edit-sample-batch' })
          .html('<i class="fa fa-pencil"></i> Edit')
          .on('click', () => onEdit(batch))
      );
    }
    $row.append($action);
    $body.append($row);
  });
  $table.append($body);
  return $table;
}

function markProfileAsHavingBatches(profileId) {
  // The options menu then offers 'Add more samples' rather than 'Register samples'
  $(`span[id="${profileId}"]`)
    .closest('.grid')
    .find('.copo-records-panel')
    .data('has-sample-batches', true)
    .attr('data-has-sample-batches', 'true');
}

function markProfileAsHavingExistingSamplesBatches(profileId) {
  // The options menu then offers 'Link existing samples'
  $(`span[id="${profileId}"]`)
    .closest('.grid')
    .find('.copo-records-panel')
    .data('has-existing-samples-batches', true)
    .attr('data-has-existing-samples-batches', 'true');
}

function openProfileSampleBatchesDialog(profileId, title) {
  $.when($.getJSON(SAMPLE_BATCH_OPTIONS_URL), $.getJSON(getSampleBatchesURL(profileId)))
    .done(function (optionsResponse, batchesResponse) {
      const options = optionsResponse[0];
      let batches = batchesResponse[0].batches;
      let editedBatchId = '';

      const $batchForm = buildBatchForm(options);
      const $tableHolder = $('<div/>', { class: 'sample-batches-holder' });
      const $formHeading = $('<h5/>', { class: 'sample-batch-form-heading' });
      const $content = $('<div/>')
        .append($('<div/>', { class: 'sample-batch-message' }).hide())
        .append($tableHolder)
        .append($formHeading)
        .append($batchForm);

      let dialog = null;

      const resetForm = () => {
        editedBatchId = '';
        setBatchFormValues($batchForm, null);
        $formHeading.text('New batch of samples');
        if (dialog) {
          dialog.getButton('btnSaveSampleBatch').html(
            '<i class="copo-components-icons glyphicon glyphicon-save"></i> Register samples'
          );
          dialog.getButton('btnCancelBatchEdit').hide();
        }
      };

      const editBatch = (batch) => {
        editedBatchId = batch.batch_id;
        setBatchFormValues($batchForm, batch);
        $formHeading.text('Change batch');
        dialog.getButton('btnSaveSampleBatch').html(
          '<i class="copo-components-icons glyphicon glyphicon-save"></i> Save changes'
        );
        dialog.getButton('btnCancelBatchEdit').show();
        showBatchDialogMessage(dialog, '');
      };

      const renderBatches = () => {
        $tableHolder.empty();
        if (batches.length) {
          $tableHolder
            .append($('<h5/>').text('Registered samples'))
            .append(
              // Scroll the list so that the form stays in view below
              $('<div/>', { class: 'table-responsive sample-batches-table-scroll' }).append(
                buildBatchesTable(batches, options, editBatch)
              )
            );
        }
      };

      dialog = BootstrapDialog.show({
        title: title,
        message: $content,
        cssClass: 'copo-modal1 form-modal',
        size: BootstrapDialog.SIZE_WIDE,
        closable: false,
        buttons: [
          {
            id: 'btnFormCloseBatchEdit',
            label: 'Close',
            cssClass: 'tiny ui basic button',
            action: (dialogRef) => dialogRef.close(),
          },
          {
            id: 'btnCancelBatchEdit',
            label: 'Cancel change',
            cssClass: 'tiny ui basic button',
            action: () => {
              resetForm();
              showBatchDialogMessage(dialog, '');
            },
          },
          {
            id: 'btnSaveSampleBatch',
            label:
              '<i class="copo-components-icons glyphicon glyphicon-save"></i> Register samples',
            cssClass: 'tiny ui basic primary button',
            action: function (dialogRef) {
              const fields = getBatchFormValues($batchForm, options);
              const errors = checkBatchFormValues(fields, options);
              if (errors.length) {
                showBatchDialogMessage(dialogRef, errors.join('<br>'), 'error');
                return;
              }

              const $saveButton = dialogRef.getButton('btnSaveSampleBatch');
              $saveButton.disable();
              $saveButton.spin();
              $.ajax({
                url: getSampleBatchesURL(profileId),
                type: 'POST',
                headers: { 'X-CSRFToken': $.cookie('csrftoken') },
                data: { ...fields, batch_id: editedBatchId },
              })
                .done(function (data) {
                  batches = data.batches || batches;
                  renderBatches();
                  if (data.status === 'success') {
                    showBatchDialogMessage(
                      dialogRef,
                      editedBatchId
                        ? 'The batch has been changed.'
                        : 'The samples have been registered.',
                      'success'
                    );
                    markProfileAsHavingBatches(profileId);
                    if (fields.samples_source === SAMPLES_SOURCE_EXISTING) {
                      markProfileAsHavingExistingSamplesBatches(profileId);
                    }
                    resetForm();
                  } else {
                    // e.g. a locked batch or Sapio failing; nothing was saved
                    showBatchDialogMessage(
                      dialogRef,
                      data.message,
                      data.status
                    );
                  }
                })
                .fail(function (xhr) {
                  showBatchDialogMessage(
                    dialogRef,
                    getResponseMessage(
                      xhr,
                      'The samples could not be registered. Please try again.'
                    ),
                    'error'
                  );
                })
                .always(function () {
                  $saveButton.enable();
                  $saveButton.stopSpin();
                });
            },
          },
        ],
      });

      renderBatches();
      resetForm();
    })
    .fail(function (xhr) {
      BootstrapDialog.alert(
        getResponseMessage(xhr, 'The registered samples could not be loaded. Please try again.')
      );
    });
}

// Only EDP managers (and data managers) can register or change samples.
registerProfileAction('register_samples', {
  isAvailable: ({ canEditDelete }) => canEditDelete,
  getLabel: ($panel) =>
    $panel.data('has-sample-batches') ? 'Add more samples' : 'Register samples',
  run: function (profileId, $button) {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
    openProfileSampleBatchesDialog(profileId, $button.attr('title'));
  },
});

// --- Linking BioSamples to batches of existing samples ---

function addLinkSamplesStyles() {
  // The profile's own samples are listed first with a line between them and
  // the samples of the user's other profiles
  if ($('#link-samples-styles').length) {
    return;
  }
  $('<style/>', { id: 'link-samples-styles' })
    .text(
      '.link-samples-dialog .select2-results__option[role="group"] + ' +
        '.select2-results__option[role="group"] { border-top: 1px solid #ccc; }' +
        '.link-samples-dialog .select2-container { width: 100% !important; }'
    )
    .appendTo('head');
}

function describeBiosample(sample) {
  const organism = [sample.scientific_name, sample.taxon_id ? `taxon ${sample.taxon_id}` : '']
    .filter(Boolean)
    .join(', ');
  return [sample.biosampleAccession, sample.sample_name, organism ? `(${organism})` : '']
    .filter(Boolean)
    .join(' - ');
}

function buildCopoSamplesSelect(copoSamples) {
  const $select = $('<select/>', {
    class: 'form-control link-copo-samples',
    name: 'sample_ids',
    multiple: true,
  });
  const addGroup = (label, samples, withProfileTitle) => {
    if (!samples.length) {
      return;
    }
    const $group = $('<optgroup/>', { label: label });
    samples.forEach((sample) => {
      const text = withProfileTitle
        ? `${describeBiosample(sample)} [${sample.profile_title}]`
        : describeBiosample(sample);
      $group.append(
        $('<option/>', {
          value: sample.source_sample_id,
          text: text,
          'data-accession': sample.biosampleAccession,
        })
      );
    });
    $select.append($group);
  };
  addGroup('This profile', copoSamples.this_profile, false);
  addGroup('Your other profiles', copoSamples.other_profiles, true);
  addGroup('Profiles shared with you', copoSamples.shared_profiles || [], true);
  return $select;
}

function buildLinkedSamplesTable(batch, onUnlink) {
  if (!batch.linked_samples.length) {
    return $('<p/>', { class: 'text-muted' }).text('No BioSamples have been linked to this batch yet.');
  }
  const $table = $('<table/>', { class: 'table table-condensed linked-samples-table' });
  const $headRow = $('<tr/>');
  ['BioSample accession', 'Name', 'Taxon ID', 'Scientific name', 'From', ''].forEach((heading) =>
    $headRow.append($('<th/>').text(heading))
  );
  $table.append($('<thead/>').append($headRow));
  const $body = $('<tbody/>');
  batch.linked_samples.forEach((sample) => {
    const $row = $('<tr/>');
    $row.append($('<td/>').text(sample.biosampleAccession));
    $row.append($('<td/>').text(sample.sample_name || '-'));
    $row.append($('<td/>').text(sample.taxon_id || '-'));
    $row.append($('<td/>').text(sample.scientific_name || '-'));
    $row.append($('<td/>').text(sample.source === 'copo' ? 'COPO' : 'ENA'));
    const $action = $('<td/>');
    if (!batch.locked) {
      $action.append(
        $('<button/>', { type: 'button', class: 'tiny ui basic button' })
          .html('<i class="fa fa-unlink"></i> Unlink')
          .on('click', () => onUnlink(sample.biosampleAccession))
      );
    }
    $row.append($action);
    $body.append($row);
  });
  return $table.append($body);
}

function openLinkSamplesDialog(profileId, title) {
  addLinkSamplesStyles();
  $.getJSON(getLinkedSamplesURL(profileId))
    .done(function (data) {
      let batches = data.batches || [];
      if (!batches.length) {
        BootstrapDialog.alert(
          'This profile has no batch of samples that are already registered with ENA.'
        );
        return;
      }
      let batchId = batches[0].batch_id;
      const findBatch = () => batches.find((batch) => batch.batch_id === batchId);

      const $batchSelect = $('<select/>', { class: 'form-control', id: 'link_batch_id' });
      batches.forEach((batch) =>
        $batchSelect.append($('<option/>', { value: batch.batch_id, text: batch.name }))
      );
      const $linkedHolder = $('<div/>', { class: 'linked-samples-holder' });
      const $copoSamples = buildCopoSamplesSelect(data.copo_samples);
      const $accessions = $('<textarea/>', {
        class: 'form-control',
        rows: 3,
        name: 'accessions',
        placeholder: 'e.g. SAMEA1234567, SAMN12345678',
      });
      const $content = $('<div/>', { class: 'link-samples-dialog' })
        .append(
          $('<p/>', { class: 'alert alert-info' }).text(
            "Link the BioSamples that this batch's samples come from. " +
              'One BioSample can be used for several samples in the LIMS manifest. ' +
              'Linked BioSamples are not submitted to ENA again.'
          )
        )
        .append($('<div/>', { class: 'sample-batch-message' }).hide())
        .append(
          $('<div/>', { class: 'form-group' })
            .append($('<label/>', { for: 'link_batch_id' }).text('Batch of samples'))
            .append($batchSelect)
        )
        .append($('<h5/>').text('Linked BioSamples'))
        .append($linkedHolder)
        .append($('<h5/>', { class: 'link-samples-form-heading' }).text('Link more BioSamples'))
        .append(
          $('<div/>', { class: 'form-group' })
            .append($('<label/>').text('Choose samples submitted through COPO'))
            .append($copoSamples)
        )
        .append(
          $('<div/>', { class: 'form-group' })
            .append(
              $('<label/>').text(
                'And/or enter BioSample accessions of public samples registered elsewhere'
              )
            )
            .append($accessions)
            .append(
              $('<p/>', { class: 'help-block' }).text(
                'Separate accessions with commas, spaces or new lines. Each one is looked up in ENA.'
              )
            )
        );

      let dialog = null;

      const render = () => {
        const batch = findBatch();
        $linkedHolder.empty().append(buildLinkedSamplesTable(batch, unlink));
        // Samples already linked to the batch are not offered again
        const linkedAccessions = batch.linked_samples.map((sample) => sample.biosampleAccession);
        $copoSamples.find('option').each(function () {
          $(this).prop('disabled', linkedAccessions.includes($(this).attr('data-accession')));
        });
        $copoSamples.trigger('change.select2');
      };

      const post = (postData, $button, fallbackMessage) => {
        if ($button) {
          $button.disable();
          $button.spin();
        }
        return $.ajax({
          url: getLinkedSamplesURL(profileId),
          type: 'POST',
          headers: { 'X-CSRFToken': $.cookie('csrftoken') },
          traditional: true,
          data: { ...postData, batch_id: batchId },
        })
          .done(function (response) {
            batches = response.batches || batches;
            render();
            showBatchDialogMessage(dialog, response.message, response.status);
            if (response.status === 'success') {
              $copoSamples.val(null).trigger('change');
              $accessions.val('');
            }
          })
          .fail(function (xhr) {
            showBatchDialogMessage(dialog, getResponseMessage(xhr, fallbackMessage), 'error');
          })
          .always(function () {
            if ($button) {
              $button.enable();
              $button.stopSpin();
            }
          });
      };

      function unlink(accession) {
        post(
          { action: 'unlink', accessions: accession },
          null,
          'The BioSample could not be unlinked. Please try again.'
        );
      }

      $batchSelect.on('change', function () {
        batchId = $(this).val();
        showBatchDialogMessage(dialog, '');
        render();
      });

      dialog = BootstrapDialog.show({
        title: title,
        message: $content,
        cssClass: 'copo-modal1 form-modal',
        size: BootstrapDialog.SIZE_WIDE,
        closable: false,
        onshown: function () {
          $copoSamples.select2({
            placeholder: 'Search by accession, name or organism',
            dropdownParent: $content,
            width: '100%',
          });
          render();
        },
        buttons: [
          {
            label: 'Close',
            cssClass: 'tiny ui basic button',
            action: (dialogRef) => dialogRef.close(),
          },
          {
            id: 'btnLinkSamples',
            label: '<i class="fa fa-link"></i> Link samples',
            cssClass: 'tiny ui basic primary button',
            action: function (dialogRef) {
              const sampleIds = $copoSamples.val() || [];
              const accessions = String($accessions.val() || '').trim();
              if (!sampleIds.length && !accessions) {
                showBatchDialogMessage(
                  dialogRef,
                  'Please choose samples or enter BioSample accessions to link.',
                  'error'
                );
                return;
              }
              post(
                { action: 'link', sample_ids: sampleIds, accessions: accessions },
                dialogRef.getButton('btnLinkSamples'),
                'The samples could not be linked. Please try again.'
              );
            },
          },
        ],
      });
    })
    .fail(function (xhr) {
      BootstrapDialog.alert(
        getResponseMessage(xhr, 'The linked samples could not be loaded. Please try again.')
      );
    });
}

// Anyone who can open the profile can link its samples, as they can upload them.
// The button is only shown for a profile with a batch of existing samples.
registerProfileAction('link_existing_samples', {
  isAvailable: ({ $panel }) => Boolean($panel.data('has-existing-samples-batches')),
  run: function (profileId, $button) {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
    openLinkSamplesDialog(profileId, $button.attr('title'));
  },
});
