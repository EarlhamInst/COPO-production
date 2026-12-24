var dialog = new BootstrapDialog({
  title: 'Upload barcoding manifest',
  message: "<div><input type='file' id='fileid' style='display:none' /></div>",
  cssClass: 'spreadsheet-modal',
  size: BootstrapDialog.SIZE_WIDE,
  buttons: [
    {
      id: 'upload_taggedseq_manifest_button',
      label: 'Upload Barcoding Manifest',
      cssClass: 'btn-primary',
      title: 'Upload barcoding manifest',
      action: function () {
        document.getElementById('file').click();
        //upload_spreadsheet($('#file').prop('files')[0])
      },
    },
    {
      id: 'save_taggedseq_button',
      label: 'Finish',
      cssClass: 'btn-primary btn-finish',
      title: 'Finish',
      disabled: true,
      action: function () {
        var $button = this; // 'this' here is a jQuery object that wrapping the <button> DOM element.
        $button.disable();
        $button.spin();
        dialog.setClosable(false);
        save_taggedseq_data();
      },
    },
    {
      label: 'Close',
      action: function (dialogItself) {
        confirmCloseDialog(dialogItself);
      },
    },
  ],
  onshown: function (dialogRef) {
    // Remove aria-hidden before focusing the modal
    dialogRef.getModal().removeAttr('aria-hidden');

    // Show the confirmation dialog if the close
    // icon in the modal title is clicked
    const $closeButton = dialogRef
      .getModal()
      .find('.bootstrap-dialog-close-button');

    // Remove any existing BootstrapDialog handlers
    $closeButton.off('click');

    // Add your custom confirm logic
    $closeButton.on('click.confirm', function (e) {
      e.preventDefault();
      e.stopPropagation();
      confirmCloseDialog(dialogRef);
    });

    // Set focus after a short delay
    setTimeout(function () {
      dialogRef.getModal().focus();
    }, 50);
  },
});

function get_checklist_id() {
  if ($('#checklist_id').length > 0) {
    return $('#checklist_id').find(':selected').val();
  } else {
    return 'ERT000002';
  }
}

$(document).ready(function () {
  profile_id = $('#profile_id').val();
  //var uid = document.location.href;
  //uid = uid.split('/');
  //uid = uid[uid.length - 2];
  var wsprotocol = 'ws://';
  var s3socket;

  if (window.location.protocol === 'https:') {
    wsprotocol = 'wss://';
  }
  var wsurl =
    wsprotocol + window.location.host + '/ws/tagged_seq_status/' + profile_id;

  s3socket = new ReconnectingWebSocket(wsurl);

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
    if (d.action === 'make_table') {
      // make table of metadata parsed from spreadsheet
      if ($.fn.DataTable.isDataTable('#' + d.html_id)) {
        $('#' + d.html_id)
          .DataTable()
          .clear()
          .destroy();
      }
      $('#' + d.html_id)
        .find('thead')
        .empty();
      $('#' + d.html_id)
        .find('tbody')
        .empty();
      var body = $('tbody');
      var count = 0;
      for (r in d.message) {
        row = d.message[r];
        var tr = $('<tr/>');
        for (c in row) {
          cell = row[c];
          if (count === 0) {
            var td = $('<th/>', {
              html: cell,
            });
          } else {
            var td = $('<td/>', {
              html: cell,
            });
          }
          tr.append(td);
        }
        if (count === 0) {
          $('#' + d.html_id)
            .find('thead')
            .append(tr);
        } else {
          $('#' + d.html_id)
            .find('tbody')
            .append(tr);
        }
        count++;
      }
      $('#sample_info').hide();
      $('#' + d.html_id).DataTable({
        scrollY: 'auto',
        scrollX: true,
      });

      $('#table_div').fadeIn(1000);
      $('#' + d.html_id)
        .DataTable()
        .draw();
      $('#tabs').fadeIn();
      $('#ena_finish_button').fadeIn();
    } /* else if (d.action === "refresh_table") {
            globalDataBuffer = d.data;
            var event = jQuery.Event("refreshtable");
            $('body').trigger(event);
        } */
    if (d.data.hasOwnProperty('table_data')) {
      globalDataBuffer = d.data;
      var event = jQuery.Event('refreshtable');
      $('body').trigger(event);
    }
  };
  // `beforeunload` runs when a file is downloaded and
  // it doesn't leave the page so `pagehide` is used instead
  window.addEventListener('pagehide', function (event) {
    s3socket.close();
  });

  //******************************Event Handlers Block*************************//
  var component = 'taggedseq';
  var copoFormsURL = '/copo/copo_forms/';
  //var copoVisualsURL = "/copo/copo_visuals/";
  var csrftoken = $.cookie('csrftoken');

  //get component metadata
  var componentMeta = get_component_meta(component);

  var args_dict = {};
  args_dict['tagged_seq_checklist_id'] = $('#checklist_id')
    .find(':selected')
    .val();
  args_dict['profile_id'] = $('#profile_id').val();
  load_records(componentMeta, args_dict); // call to load component records
  $('.download-blank-manifest-template').attr(
    'href',
    $('#blank_manifest_url_' + args_dict['tagged_seq_checklist_id']).val()
  );

  //register_resolvers_event(); //register event for publication resolvers

  //instantiate/refresh tooltips
  refresh_tool_tips();

  //trigger refresh of table
  $('body').on('refreshtable', function (event, payload) {
    do_render_component_table(globalDataBuffer, componentMeta);
    refreshSelect2(payload); // Refresh select2 searchable dropdown menu options
  });

  //handle task button event
  $('body').on('addbuttonevents', function (event) {
    do_record_task(event);
  });

  //add new component button
  $(document).on(
    'click',
    '.new-taggedseq-spreadsheet-template',
    function (event) {
      url =
        '/copo/copo_taggedseq/ena_taggedseq_manifest_validate/' +
        profile_id +
        '?checklist_id=' +
        get_checklist_id();
      dialog.realize();
      dialog.getModal().addClass('spreadsheet-modal');
      dialog.setMessage($('<div></div>').load(url));
      dialog.open();
      dialog.getButton('save_taggedseq_button').disable();

      $('.modal-dialog')
        .find('#file')
        .off('change')
        .on('change', function (event) {
          file = $(this).prop('files')[0];
          if (file == undefined) return;
          dialog.getButton('upload_taggedseq_manifest_button').disable();
          dialog.getButton('upload_taggedseq_manifest_button').spin();
          dialog.setClosable(false);
          upload_spreadsheet(file);
        });
    }
  );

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
    args_dict['tagged_seq_checklist_id'] = this.value;
    args_dict['profile_id'] = profile_id;
    load_records(componentMeta, args_dict); // call to load component records
  });

  // Set colour of 'help_add_button' button and 'new-samples-spreadsheet-template'
  // button based on profile type
  var profile_type = document
    .getElementById('profile_type')
    .value.toLowerCase();
  var colour = profile_type_def[profile_type]['widget_colour'];
  $('#help_add_button').css('color', 'white').css('background-color', colour);
  $('.new-taggedseq-spreadsheet-template')
    .css('color', 'white')
    .css('background-color', colour);
  /*
  if (document.getElementById('profile_type').value.includes('ASG')) {
    $('#help_add_button').addClass('violet');
    $('.new-taggedseq-spreadsheet-template').addClass('violet');
  } else if (document.getElementById('profile_type').value.includes('DTOL')) {
    $('#help_add_button').addClass('green');
    $('.new-taggedseq-spreadsheet-template').addClass('green');
  } else if (document.getElementById('profile_type').value.includes('ERGA')) {
    $('#help_add_button').addClass('pink');
    $('.new-taggedseq-spreadsheet-template').addClass('pink');
  } else {
    // Button colour for other profile types
    // $('#help_add_button').addClass('green');
    // $('.new-reads-spreadsheet-template').addClass('green');
  }
  */

  //******************************Event Handlers Block*************************//

  //details button hover
  /*
    $(document).on("mouseover", ".detail-hover-message", function (event) {
        $(this).prop('title', 'Click to view ' + component + ' details');
    });
    */

  //$(".new-reads-spreadsheet-template").addClass("btn btn-info").attr("data-toggle", "modal").attr("data-target", "#uploadModal")

  //******************************Functions Block******************************//

  function do_record_task(event) {
    var task = event.task.toLowerCase(); //action to be performed e.g., 'Edit', 'Delete'
    var tableID = event.tableID; //get target table

    //retrieve target records and execute task
    var table = $('#' + tableID).DataTable();
    var records = []; //
    $.map(table.rows('.selected').data(), function (item) {
      records.push(item);
    });

    //add task
    // if (task == 'add') {
    //   url = '/copo/copo_seq_annotation/ena_annotation/' + profile_id;
    //   handle_add_n_edit(url);
    // } else if (task == 'edit') {
    //   url =
    //     '/copo/copo_seq_annotation/ena_annotation/' +
    //     profile_id +
    //     '/' +
    //     records[0].record_id;
    //   handle_add_n_edit(url);
    // } else {
    var args_dict = {};
    args_dict['tagged_seq_checklist_id'] = $('#checklist_id')
      .find(':selected')
      .val();
    form_generic_task('taggedseq', task, records, args_dict);
    // }
  }

  $('body').on('posttablerefresh', function (event) {
    table = $('#' + componentMeta.tableID).DataTable();
    //var numCols = $('#' + componentMeta.tableID + ' thead th').length;
    var numCols = table.columns().nodes().length;
    table.rows().nodes().to$().addClass('highlight_accession');

    for (var i = 0; i < numCols; i++) {
      if ($(table.column(i).header()).text() == 'ACCESSION') {
        var no_accession_indices = table
          .rows()
          .eq(0)
          .filter(function (rowIdx) {
            return table.cell(rowIdx, i).data() == '' ? true : false;
          });
        table
          .rows(no_accession_indices)
          .nodes()
          .to$()
          .addClass('highlight_no_accession');
      }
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
    /*
    $('.ena-accession').each(function (i, obj) {
      if ($(obj).prop('tagName') != 'TH' && $(obj).text() != '') {
        $(obj).html(
           `<a class='no-underline' href='${get_repo_accession_url("ena", $(obj).text())}' target='_blank'>` +
            $(obj).text() +
          '</a>'
        );
      }
    });
    */
  });
});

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
      url: '/copo/copo_taggedseq/parse_ena_taggedseq_spreadsheet/',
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
      dialog.getButton('upload_taggedseq_manifest_button').enable();
      dialog.setClosable(true);
      dialog.getButton('upload_taggedseq_manifest_button').stopSpin();
      //console.log(data)
      responseText = data.responseText;
      if (responseText != '') {
        BootstrapDialog.show({
          title: 'Error',
          message: 'Error ' + data.status + ': ' + data.responseText,
        });
      }
    })
    .done(function (data) {
      // Hide upload button if 'Finish' button is visible and upload was successful
      dialog
        .getButton('upload_taggedseq_manifest_button')
        .stopSpin()
        .disable()
        .hide();
      dialog.getButton('save_taggedseq_button').enable();
      dialog.setClosable(true);
    });
}

function save_taggedseq_data() {
  $.ajax({
    url: '/copo/copo_taggedseq/save_ena_taggedseq_records',
  }).done(function (data) {
    result_dict = {};
    result_dict['status'] = 'success';
    result_dict['message'] = 'Barcoding records are saved';
    do_crud_action_feedback(result_dict);
    dialog.close();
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
