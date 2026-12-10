var current_study_id = '';
var component;
//var schema_name = $("#schema_name").val();

function get_checklist_id() {
  if ($('#checklist_id').length > 0) {
    return $('#checklist_id').find(':selected').val();
  } else {
    return 'singlecell';
  }
}

function get_selected_checklist_name() {
  if ($('#checklist_id').length > 0) {
    // return $('#checklist_id').find(':selected').html();
    return $('#checklist_id').find(':selected').text().trim();
  } else {
    return 'singlecell';
  }
}

// If the chosen manifest group (e.g. a batch of samples under an EDP profile)
// lists the checklists it can use, only offer those and select the first of
// them if the current one cannot be used
function restrictChecklistsToManifestGroup() {
  const $group = $('#manifest_group').find(':selected');
  const checklistIds = String($group.data('checklist-ids') || '')
    .split(',')
    .filter(Boolean);
  if (!checklistIds.length) {
    return;
  }
  $('#checklist_id option').each(function () {
    $(this).prop('disabled', !checklistIds.includes($(this).val()));
  });
  if (!checklistIds.includes(get_checklist_id()) && checklistIds.length) {
    $('#checklist_id').val(checklistIds[0]);
  }
  $('.searchable-select').trigger('change.select2');
}

function initialise_checklist_id() {
  if ($('#checklist_id').length > 0) {
    first = true;
    var profile_checklist_ids = document.getElementById(
      'profile_checklist_ids'
    ).value;
    $('#checklist_id option').each(function () {
      if (profile_checklist_ids.includes($(this).val())) {
        // Add attribute to indicate data presence for this checklist/manifest option
        // $(this).text('● ' + $(this).text());
        $(this).attr('data-has-data', 'true');

        if (first) {
          $(this).prop('selected', true);
          // Trigger change event for searchable select
          $('.searchable-select').val($(this).val()).trigger('change');
          first = false;
        }
      }
    });
  }
  // Refresh select2 dropdown
  $('.searchable-select').trigger('change.select2');
}

function reset_value() {
  $('#singlecell_data_tabs').empty();
  $('#singlecell_data_tab_content').empty();
  current_study_id = '';
}

var columnDefs = [];

$(document).on('document_ready', function () {
  profile_id = $('#profile_id').val();
  //var uid = document.location.href;
  //uid = uid.split('/');
  //uid = uid[uid.length - 2];
  var wsprotocol = 'ws://';
  var s3socket;
  var schema_name = $('#schema_name').val();

  if (window.location.protocol === 'https:') {
    wsprotocol = 'wss://';
  }
  var wsurl =
    wsprotocol + window.location.host + '/ws/singlecell_status/' + profile_id;
  var submission_wsurl =
    wsprotocol + window.location.host + '/ws/submission_status/' + profile_id;

  s3socket = new ReconnectingWebSocket(wsurl);
  submissionSocket = new ReconnectingWebSocket(submission_wsurl);
  submissionSocket.onclose = function (e) {
    console.log('submissionSocket closing ', e);
  };
  submissionSocket.onopen = function (e) {
    console.log('submissionSocket opened ', e);
  };

  submissionSocket.onmessage = function (e) {
    d = JSON.parse(e.data);

    // Study/sample submission completion is signalled by a bare
    // {type: 'submission_status', submission_id} frame (no html_id/message/
    // action -- see ghlper.update_submission_status()), telling listeners to
    // go fetch the real transcript rather than carrying it inline. The rest
    // of this handler only understands the notify_frontend() shape (html_id/
    // message/action), so a frame like this fell through with no message and
    // no action, silently doing nothing -- the completion notification (e.g.
    // "Study STUDY004 accepted by ENA. Accession: PRJEB...") never reached
    // #submission-activity-log. copo_submission.js has an equivalent handler,
    // but it isn't loaded on this page, so this page needs its own.
    if (d.type === 'submission_status' && d.submission_id) {
      $.ajax({
        url: '/copo/copo_read/get_submission_status/',
        type: 'POST',
        headers: { 'X-CSRFToken': $.cookie('csrftoken') },
        data: { submission_ids: JSON.stringify([d.submission_id]) },
        success: function (data) {
          for (const key of Object.keys(data)) {
            var rec = data[key];
            if (rec.transcript_status && rec.transcript_message) {
              var action =
                rec.transcript_status === 'error'
                  ? 'error'
                  : rec.transcript_status === 'info'
                    ? 'info'
                    : 'success';
              displayAlert(action, rec.transcript_message);
            }
          }
        },
      });
      return;
    }

    const { $el: $element, inModal: isModalVisible } = getAlertElement(
      d.html_id
    );
    const rawMessage = d.message;
    const hasMessage =
      typeof rawMessage === 'string' && rawMessage.trim().length > 0;
    const message = hasMessage ? rawMessage.trim() : '';

    // Only show an alert if a message exists
    if (hasMessage) {
      // Dismiss helper content if applicable
      hideModalInstructionText(message, d.action);

      if (isModalVisible) {
        // If modal is visible then, show an alert inside it
        const allAlertClasses = Object.values(alertClassMap).join(' ');
        $element
          .html(message)
          .removeClass(allAlertClasses)
          .addClass(alertClassMap[d.action] || 'alert-info')
          .fadeIn(50);
      } else if (d.action && $element.length) {
        // else, show an alert message within the 'Info' sidebar tab on the page
        displayAlert(d.action, message);
      }
    }

    // Special handling for actions
    if (d.action === 'refresh_table') {
      var args_dict = {};
      args_dict['singlecell_checklist_id'] = get_checklist_id();
      args_dict['profile_id'] = $('#profile_id').val();
      args_dict['schema_name'] = schema_name;
      load_records(componentMeta, args_dict, columnDefs); // call to load component records
    }
  };

  s3socket.onclose = function (e) {
    console.log('s3socket closing ', e);
  };
  s3socket.onopen = function (e) {
    console.log('s3socket opened ', e);
  };
  s3socket.onmessage = function (e) {
    d = JSON.parse(e.data);
    const { $el: $element, inModal: isModalVisible } = getAlertElement(
      d.html_id
    );
    const rawMessage = d.message;
    const hasMessage =
      typeof rawMessage === 'string' && rawMessage.trim().length > 0;
    const message = hasMessage ? rawMessage.trim() : '';

    // Only show an alert if a message exists
    if (hasMessage) {
      // Dismiss helper content if applicable
      hideModalInstructionText(message, d.action);

      if (isModalVisible) {
        // If modal is visible then, show an alert inside it
        const allAlertClasses = Object.values(alertClassMap).join(' ');
        $element
          .html(message)
          .removeClass(allAlertClasses)
          .addClass(alertClassMap[d.action] || 'alert-info')
          .fadeIn(50);
      } else if (d.action && $element.length) {
        // else, show an alert message within the 'Info' sidebar tab on the page
        displayAlert(d.action, message);
      }
    }

    // Special handling for actions
    if (d.action === 'error') {
      $('#export_error_button').prop('disabled', false);
    } else if (d.action === 'make_table') {
      tabs = $('#singlecell-tabs');
      tab_content = $('#singlecell-tab-content');
      tabs.empty();
      tab_content.empty();
      is_first_component = true;
      profile_id = $('#profile_id').val();
      d.data['components'].forEach((component) => {
        li = $('<li/>').addClass('nav-item');
        a = $('<a/>')
          .addClass('nav-link')
          .attr('id', component + '-tab')
          .attr('data-toggle', 'tab')
          .attr('href', '#' + component + '_' + profile_id)
          .attr('role', 'tab')
          .attr('aria-controls', component)
          .attr('aria-selected', 'false')
          .html(component.replace(/_/g, ' ').toUpperCase());

        li.append(a);
        tabs.append(li);

        table_name = 'singlecell_parse_table_' + component;
        div = $('<div/>')
          .addClass('tab-pane')
          .addClass('fade')
          .attr('id', component + '_' + profile_id)
          .attr('role', 'tabpanel')
          .attr('aria-labelledby', component + '-tab');
        table = $('<table/>')
          .attr('id', table_name)
          .addClass('table')
          .addClass('table-striped')
          .addClass('table-bordered');
        thead = $('<thead/>');
        tbody = $('<tbody/>');
        table.append(thead);
        table.append(tbody);
        div.append(table);
        tab_content.append(div);

        if (is_first_component) {
          li.addClass('active');
          div.addClass('active in');
          is_first_component = false;
        }

        var is_first_row = true;
        for (r in d.message[component]) {
          row = d.message[component][r];
          var tr = $('<tr/>');
          for (c in row) {
            cell = row[c];
            var td = $('<td/>', {
              html: cell,
            });
            if (is_first_row) {
              td = $('<th/>', {
                html: cell.replace(/_/g, ' ').toUpperCase(),
              });
            }
            tr.append(td);
          }
          if (is_first_row) {
            thead.append(tr);
          } else {
            table.append(tr);
          }
          is_first_row = false;
        }

        table
          .DataTable({
            scrollY: 'auto',
            scrollX: true,
          })
          .draw();
      });

      $('a[data-toggle="tab"]').on('shown.bs.tab', function (e) {
        active_tab = $(e.target).attr('aria-controls');
        table = $('#singlecell_parse_table_' + active_tab).DataTable();
        table.columns.adjust().draw();
      });

      //$('#singlecell_info').hide();
      //$('#singlecell-tabs').fadeIn();
      $('#table_div').fadeIn(1000);
      $('#ena_finish_button').fadeIn();
    } else if (d.action === 'refresh_table') {
      var args_dict = {};
      args_dict['singlecell_checklist_id'] = get_checklist_id();
      args_dict['profile_id'] = $('#profile_id').val();
      args_dict['schema_name'] = schema_name;
      load_records(componentMeta, args_dict, columnDefs); // call to load component records
    } else if (d.action === 'file_processing_status') {
      table = $('#singlecell_table').DataTable();
      //clear old, set new data
      table.rows().deselect();
      table.clear().draw();
      table.rows.add(d.data['table_data']).draw();
      table.columns.adjust().draw();
      table.search('').columns().search('').draw();

      $('.alert:visible .alert-message')
        .filter((_, el) => {
          // Prevent duplicate '... Done' suffix
          const t = el.innerText.trim();
          return t === message && !t.endsWith('... Done');
        })
        .first()
        .html(`${message}... Done`);
    }
  };
  window.addEventListener('beforeunload', function (event) {
    s3socket.close();
  });

  //******************************Event Handlers Block*************************//
  component = $('#nav_component_name').val();
  var copoFormsURL = '/copo/copo_forms/';
  //var copoVisualsURL = "/copo/copo_visuals/";
  var csrftoken = $.cookie('csrftoken');

  //get component metadata
  var componentMeta = get_component_meta(component);

  //load_records(componentMeta); // call to load component records

  initialise_checklist_id();
  restrictChecklistsToManifestGroup();
  var args_dict = {
    singlecell_checklist_id: get_checklist_id(),
    schema_name: schema_name,
  };
  $('.download-blank-manifest-template').attr(
    'href',
    $('#blank_manifest_url_' + get_checklist_id()).val()
  );
  args_dict['profile_id'] = $('#profile_id').val();
  load_records(componentMeta, args_dict, columnDefs); // call to load component records

  //register_resolvers_event(); //register event for publication resolvers

  //instantiate/refresh tooltips
  refresh_tool_tips();

  //trigger refresh of table
  $('body').on('refreshtable', function (event, payload) {
    current_study_id = '';
    do_render_component_table_tabs(globalDataBuffer, componentMeta);
    refreshSelect2(payload); // Refresh select2 searchable dropdown menu options
  });

  //handle task button event
  $('body').on('addbuttonevents', function (event) {
    do_record_task(event);
  });

  // Close the alert message once the close button is clicked
  // since the bootstrap event is strangely not registered to do so
  $(document).on('click', '#page_alert_panel .alert .close', function () {
    $(this).closest('.alert').remove();
  });

  // Upload manifest logic
  $(document)
    .off('click', '.new-singlecell-spreadsheet-template')
    .on('click', '.new-singlecell-spreadsheet-template', function (event) {
      // Check whether a manifest can be uploaded for the component
      // e.g. for LIMS manifest submissions under EDP profiles,
      // samples must have already been submitted.
      // If the check fails, display a warning message.
      proceedIfCheckPasses(
        'check_manifest_upload',
        component,
        'Manifest upload unavailable',
        'The manifest could not be uploaded.',
        showManifestUploadModal
      );
    });

  // Download blank manifest logic
  $(document).on('click', '.download-blank-manifest-template', function (e) {
    e.preventDefault();
    let manifestURL = withManifestGroup($(this).attr('href'));

    // Check whether a blank manifest can be downloaded for the component
    // e.g. for LIMS manifest submissions under EDP profiles,
    // samples must have already been submitted and some Sapio samples
    // must still be remaining to be submitted.
    // If the check fails, display a warning message.
    proceedIfCheckPasses(
      'check_blank_manifest',
      component,
      'Blank manifest unavailable',
      'The blank manifest could not be downloaded.',
      function () {
        window.location.href = manifestURL;
      },
      getManifestGroupData()
    );
  });

  $('#singlecell_spreadsheet_modal').on('show.bs.modal', function (event) {
    var modal = $(this);
    modal.find('#upload_singlecell_manifest_button').prop('disabled', false);
    modal.find('#export_error_button').prop('disabled', true);
    modal.find('#save_singlecell_button').prop('disabled', true);

    modal
      .find('#upload_singlecell_manifest_button')
      .off('click')
      .on('click', function (event) {
        modal.find('#file').click();
      });

    modal
      .find('#export_error_button')
      .off('click')
      .on('click', function (event) {
        doDL($('#singlecell_info').html());
      });

    modal
      .find('#save_singlecell_button')
      .off('click')
      .on('click', function (event) {
        $(this).prop('disabled', true);
        modal.find('#upload_singlecell_manifest_button').prop('disabled', true);
        save_singlecell_data();
      });

    modal
      .find('#file')
      .off('change')
      .on('change', function (event) {
        if (
          $(this).prop('files') == undefined ||
          $(this).prop('files').length == 0
        ) {
          return;
        }
        modal.find('#upload_singlecell_manifest_button').prop('disabled', true);
        modal.find('#export_error_button').prop('disabled', true);
        modal.find('#save_singlecell_button').prop('disabled', 'true');

        tabs = $('#singlecell-tabs');
        tab_content = $('#singlecell-tab-content');
        tabs.empty();
        tab_content.empty();

        upload_spreadsheet($(this).prop('files')[0]);
      });

    // Attach listener to close buttons
    modal
      .find('.modal-close-btn')
      .off('click')
      .on('click', function (e) {
        // Prevent the default close behaviour
        e.preventDefault();
        e.stopPropagation();
        confirmCloseDialog(modal);
      });
  });

  // e.g. each EDP batch has its own LIMS manifest and only the
  // checklists for its sample type can be used
  $('#manifest_group').change(function () {
    const previousChecklistId = get_checklist_id();
    restrictChecklistsToManifestGroup();
    if (get_checklist_id() !== previousChecklistId) {
      $('#checklist_id').trigger('change');
    }
  });

  $('#checklist_id').change(function () {
    $('.searchable-select').trigger('change.select2'); // Refresh select2 dropdown
    if ($.fn.dataTable.isDataTable('#' + componentMeta.tableID)) {
      //if table instance already exists, then do refresh
      table = $('#' + componentMeta.tableID).DataTable();
      table.clear().destroy();
      $('#' + componentMeta.tableID).empty();
    }
    $('.download-blank-manifest-template').attr(
      'href',
      $('#blank_manifest_url_' + this.value).val()
    );

    reset_value();
    var args_dict = {};
    args_dict['singlecell_checklist_id'] = this.value;
    args_dict['profile_id'] = $('#profile_id').val();
    args_dict['schema_name'] = schema_name;
    load_records(componentMeta, args_dict, columnDefs); // call to load component records
  });

  // Set colour of 'help_add_button' button and 'new-samples-spreadsheet-template'
  // button based on profile type
  var profile_type = document
    .getElementById('profile_type')
    .value.toLowerCase();
  var colour = profile_type_def[profile_type]['widget_colour'];
  $('#help_add_button').css('color', 'white').css('background-color', colour);
  $('.new-singlecell-spreadsheet-template')
    .css('color', 'white')
    .css('background-color', colour);

  $('body').on('posttablerefresh', function (event) {
    if (event.tableID == componentMeta.tableID + '_study') {
      if (current_study_id == '') {
        current_study_id = $('#' + event.tableID + ' tbody tr:first').attr(
          'id'
        );
        $('#' + event.tableID + ' tbody tr:first td:eq(1)').click();
      } else {
        if ($('#' + current_study_id).hasClass('selected')) {
        } else {
          $('#' + current_study_id + ' td:eq(1)').click();
        }
      }
    }
    table = $('#' + event.tableID).DataTable();
    //var numCols = $('#' + component + '_table thead th').length;
    var numCols = table.columns().nodes().length;

    // Clear previous row highlighting so that a table row
    // never carries more than one class
    table
      .rows()
      .nodes()
      .to$()
      .removeClass(
        'highlight_accession highlight_no_accession highlight_rejected'
      );

    // Collect the repository status columns
    // e.g. 'status_ena', 'status_zenodo'
    var status_columns = [];
    for (var i = 0; i < numCols; i++) {
      var data_src = table.column(i).dataSrc();
      if (typeof data_src === 'string' && data_src.startsWith('status_')) {
        status_columns.push({
          index: i,
          repository: data_src.substring('status_'.length),
        });
      }
    }

    // A row is red if any repository rejected it, green if any repository
    // has accepted it and returned an accession, otherwise amber.
    // Tables without status columns stay green.
    table.rows().every(function (rowIdx) {
      var row_data = this.data();
      var is_rejected = status_columns.some(function (column) {
        return table.cell(rowIdx, column.index).data() === 'rejected';
      });
      if (is_rejected) {
        $(this.node()).addClass('highlight_rejected');
        return;
      }
      var is_accessioned =
        status_columns.length === 0 ||
        status_columns.some(function (column) {
          var accession = row_data['accession_' + column.repository];
          return (
            table.cell(rowIdx, column.index).data() === 'accepted' &&
            typeof accession === 'string' &&
            accession.trim() !== ''
          );
        });
      $(this.node()).addClass(
        is_accessioned ? 'highlight_accession' : 'highlight_no_accession'
      );
    });

    for (var i = 0; i < numCols; i++) {
      if ($(table.column(i).header()).text() == 'ENA FILE PROCESSING STATUS') {
        var error = table
          .rows()
          .eq(0)
          .filter(function (rowIdx) {
            file_processing_status = table.cell(rowIdx, i).data();
            if (
              file_processing_status == '' ||
              file_processing_status.includes('File archived')
            )
              return false;
            else return true;
          });
        table
          .rows(error)
          .nodes()
          .to$()
          .addClass('highlight_error_file_processing_status');
      }
    }
  });

  $(document).on(
    'click',
    '#' + componentMeta.tableID + '_study tbody tr >td',
    function (e) {
      selected_id = $(e.currentTarget).closest('tr').attr('id');
      if (selected_id != current_study_id) {
        $('#' + current_study_id).removeClass('selected');
        $(e.currentTarget).addClass('selected');
        current_study_id = selected_id;
        id = selected_id.substring(selected_id.lastIndexOf('_') + 1);
        load_records(
          componentMeta,
          {
            singlecell_checklist_id: get_checklist_id(),
            profile_id: $('#profile_id').val(),
            study_id: id,
          },
          columnDefs
        );
      }
    }
  );
});

//****************************** Functions block ******************************//
function do_record_task(event) {
  var task = event.task.toLowerCase(); //action to be performed e.g., 'Edit', 'Delete'
  var tableID = event.tableID; //get target table
  var profile_id = $('#profile_id').val(); //get profile id
  var schema_name = $('#schema_name').val(); //get schema name

  //retrieve target records and execute task
  var table = $('#' + tableID).DataTable();
  var records = []; //
  $.map(table.rows('.selected').data(), function (item) {
    records.push(item);
  });

  var args_dict = {
    singlecell_checklist_id: get_checklist_id(),
    schema_name: schema_name,
  };

  // Download sample manifest
  if (task == 'download-singlecell-manifest') {
    $('#download-singlecell-manifest-link').attr(
      'href',
      $('#schema_url_prefix').val() +
        'download_manifest/' +
        profile_id +
        '/' +
        schema_name +
        '/' +
        records[0].study_id
    );
    $('#download-singlecell-manifest-link span').trigger('click');
    return;
  } else {
    var study_id = '';
    for (var i = 0; i < records.length; i++) {
      if (study_id == '') {
        study_id = records[i].study_id;
      } else if (study_id != records[i].study_id) {
        study_id = '';
        break;
      }
    }
    args_dict['study_id'] = study_id;

    // Before an ENA submission, make sure we know which credentials to use:
    // the user's own (if valid) or a one-off COPO default chosen in a popup.
    if (task == 'submit_singlecell_ena') {
      ensureRepositoryCredentialsThenSubmit(
        'singlecell',
        'ena',
        task,
        records,
        args_dict
      );
    } else {
      form_generic_task('singlecell', task, records, args_dict);
    }
  }
}

function upload_spreadsheet(file) {
  $('#warning_info').fadeOut('fast');
  $('#warning_info2').fadeOut('fast');
  var csrftoken = $.cookie('csrftoken');
  form = new FormData();
  form.append('checklist_id', get_checklist_id());
  form.append('file', file);
  var percent = $('.percent');
  jQuery
    .ajax({
      url:
        $('#schema_url_prefix').val() +
        'parse_singlecell_spreadsheet/' +
        $('#profile_id').val() +
        '/' +
        $('#schema_name').val() +
        '/',
      data: form,
      cache: false,
      contentType: false,
      processData: false,
      method: 'POST',
      type: 'POST', // For jQuery < 1.9
      headers: { 'X-CSRFToken': csrftoken },
      xhr: function () {
        var xhr = jQuery.ajaxSettings.xhr();
        xhr.upload.onprogress = function (evt) {
          var percentVal = Math.round((evt.loaded / evt.total) * 100);
          percent.html('<b>' + percentVal + '%</b>');
          console.log('progress', percentVal);
        };
        xhr.upload.onload = function () {
          percent.html('');
          console.log('DONE!');
        };
        return xhr;
      },
    })
    .fail(function (data) {
      $('#singlecell_spreadsheet_modal')
        .find('#upload_singlecell_manifest_button')
        .prop('disabled', false);
      console.log(data);
      responseText = data.responseText;
      $('#file').val('');
      /*
      if (responseText != '') {
        BootstrapDialog.show({
          title: 'Error',
          message: 'Error ' + data.status + ': ' + data.responseText,
          type: BootstrapDialog.TYPE_DANGER
        });
      }
      */
    })
    .done(function (data) {
      // Hide upload button if 'Finish' button is visible and upload was successful
      $('#singlecell_spreadsheet_modal')
        .find('#upload_singlecell_manifest_button')
        .prop('disabled', false);
      $('#singlecell_spreadsheet_modal')
        .find('#save_singlecell_button')
        .prop('disabled', false);
      $('#file').val('');
    });
}

function showManifestUploadModal() {
  $('#singlecell_spreadsheet_modal #span_checklist').html(
    get_selected_checklist_name()
  );
  $('#singlecell_spreadsheet_modal').modal({
    //"closable": false,
    show: true,
    size: BootstrapDialog.SIZE_WIDE,
  });
}

function save_singlecell_data() {
  $.ajax({
    url:
      $('#schema_url_prefix').val() +
      'save_singlecell_records/' +
      $('#profile_id').val() +
      '/' +
      $('#schema_name').val() +
      '/',
  })
    .fail(function (data) {
      $('#singlecell_spreadsheet_modal')
        .find('#upload_singlecell_manifest_button')
        .prop('disabled', false);
      console.log(data);
      responseText = data.responseText;
      if (responseText != '') {
        BootstrapDialog.show({
          title: 'Error',
          message: data.responseText, // 'Error ' + data.status + ': ' + data.responseText,
          type: BootstrapDialog.TYPE_DANGER,
        });
      }
    })
    .done(function (data) {
      result_dict = {};
      result_dict['status'] = 'success';
      result_dict['message'] = 'Records are saved';
      do_crud_action_feedback(result_dict);
      $('#singlecell_spreadsheet_modal').modal('hide');
      globalDataBuffer = data;

      if (data.hasOwnProperty('table_data')) {
        // var event = jQuery.Event('refreshtable');
        // $('body').trigger(event);
        $('body').trigger('refreshtable', {
          action: 'save',
          checklist_id: get_checklist_id(),
        });
      }
    });
}

function doDL(s) {
  function dataUrl(data) {
    return 'data:x-application/text,' + escape(data);
  }
  var downloadLink = document.createElement('a');
  downloadLink.href = dataUrl(s);
  downloadLink.download = 'error.html';

  document.body.appendChild(downloadLink);
  downloadLink.click();
  document.body.removeChild(downloadLink);
}
