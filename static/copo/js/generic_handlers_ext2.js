//**some re-usable functions across different modules
var copoFormsURL = '/copo/copo_forms/';
var copoVisualsURL = '/copo/copo_visualize/';
var server_side_select = {}; //holds selected ids for table data - needed in server-side processing

const alertClassMap = {
  info: 'alert-info',
  warning: 'alert-warning',
  success: 'alert-success',
  error: 'alert-danger',
};

// Show/hide the sidebar info tab based on whether there's alert content.
// The sidebar itself is always open by default — users can manually collapse
// it via #toggleSidebarInfoBtn.
function toggleSidebarInfoVisibility() {
  const $infoPanel = $('#page_alert_panel');
  const $infoTab = $('.copo-sidebar-info');
  const $sidebar = $('.copo-sidebar');
  const $mainContent = $('.copo-main');
  const hasContent = $infoPanel.children().length > 0;

  if (hasContent) {
    $infoTab.show();
    $('.copo-sidebar-tabs li.copo-sidebar-info').show();
  } else {
    $infoTab.hide();
    $('.copo-sidebar-tabs li.copo-sidebar-info').hide();
  }

  // Ensure sidebar is open by default (unless the user has manually collapsed it)
  if (!$sidebar.data('user-collapsed')) {
    $sidebar.show();
    $mainContent.removeClass('sidebar-collapsed');
  }

  // Update the toggle button arrow to reflect sidebar state
  const $arrow = $('#toggleSidebarInfoBtn .toggle-sidebar-arrow');
  const $btn = $('#toggleSidebarInfoBtn');
  if ($sidebar.is(':visible')) {
    $arrow.removeClass('fa-chevron-left').addClass('fa-chevron-right');
    $btn.removeClass('active');
  } else {
    $arrow.removeClass('fa-chevron-right').addClass('fa-chevron-left');
    $btn.addClass('active');
  }
}

// Automatically show/hide sidebar when content is added or removed.
// Uses a short delay to ensure the sidebar DOM is fully rendered.
$(window).on('load', function () {
  const sidebarPanel = document.getElementById('page_alert_panel');
  if (sidebarPanel) {
    new MutationObserver(function () {
      toggleSidebarInfoVisibility();
    }).observe(sidebarPanel, {
      childList: true,
      subtree: true,
    });
    // Set initial state
    toggleSidebarInfoVisibility();
  }
});

// Toggle sidebar via the info button (available on all 2-col pages)
$(document).on('click', '#toggleSidebarInfoBtn', function () {
  const $sidebar = $('.copo-sidebar');
  const $mainContent = $('.copo-main');
  const $arrow = $(this).find('.toggle-sidebar-arrow');
  const $btn = $(this);
  const isVisible = $sidebar.is(':visible');

  if (isVisible) {
    $sidebar.hide().data('user-collapsed', true);
    $mainContent.addClass('sidebar-collapsed');
    $btn.addClass('active');
    $arrow.removeClass('fa-chevron-right').addClass('fa-chevron-left');
  } else {
    $sidebar.show().data('user-collapsed', false);
    $mainContent.removeClass('sidebar-collapsed');
    $btn.removeClass('active');
    $arrow.removeClass('fa-chevron-left').addClass('fa-chevron-right');
  }
});

// Set custom page length options for the DataTables dropdown menu
$.extend($.fn.dataTable.defaults, {
  language: {
    lengthMenu: 'show _MENU_ records',
  },
  lengthMenu: [
    [10, 25, 50, 75, 100, 500, 1000, 2000, 3000, 4000, 5000], // values
    [10, 25, 50, 75, 100, 500, 1000, 2000, 3000, 4000, 5000], // labels (displayed in the dropdown)
  ],
});

$(document).ready(function () {
  //dismiss alert
  $(document).on('click', '.alertdismissOK', function () {
    WebuiPopovers.hideAll();
  });

  // Initialize sidebar visibility on page load
  toggleSidebarInfoVisibility();
});

function render_thumbnail_image_column_function(data, type, row, meta) {
  profile_id = $('#profile_id').val();
  if (data == null || data == '') {
    return '';
  }
  if (type === 'display') {
    src = data.toLowerCase();
    extension = src.substring(src.lastIndexOf('.'));
    if (image_file_extensions.includes(extension)) {
      src = data;
      image_folder = upload_url + '/' + profile_id + '/';
      last_index_of_dot = src.lastIndexOf('.');
      src =
        src.substring(0, last_index_of_dot) +
        '_thumb' +
        src.substring(last_index_of_dot);
      //var image_html = '<a  target="_blank" href="'+ image_folder + data + '"><img title="' + data + '" src="'+ image_folder + src + '" /></a>';
      var image_html =
        '<img title="' +
        data +
        '" src="' +
        image_folder +
        src +
        '" onerror="this.onerror=null;this.title=\'image is being downloaded\';" />';
      return image_html;
    } else {
      return data;
    }
  } else {
    return data;
  }
}

function render_repo_accession(repo) {
  return function (data, type, row, meta) {
    if (data == null || data == '') {
      return '';
    }
    if (type === 'display') {
      var url = get_repo_accession_url(repo, data);
      if (!url) {
        return data;
      }
      return '<a target="_blank" href="' + url + '">' + data + '</a>';
    } else {
      return data;
    }
  };
}

function renderRepoAccessionLink(repo, accessionField) {
  // Shows the column's value as a link to the repository record whose
  // accession is in the row's 'accessionField' field
  return function (data, type, row) {
    if (type !== 'display' || data == null || data === '') {
      return data;
    }
    const accession = row ? row[accessionField] : '';
    const url = accession ? get_repo_accession_url(repo, accession) : '';
    if (!url) {
      return data;
    }
    return `<a target="_blank" rel="noopener noreferrer" href="${url}">${data}</a>`;
  };
}

function addComponentMessage(componentName) {
  // Adds additional information to the component page
  let pageDescription = $('.page-welcome-message-template').find(
    `.msg-${componentName}`
  );

  let $pageDescriptionElement = $(`.page-welcome-message-${componentName}`);

  if (pageDescription.length && $pageDescriptionElement.length) {
    $pageDescriptionElement.html(pageDescription.html().trim());
  } else {
    // console.warn(`Page welcome message not found for ${componentName}`);
    if (!$pageDescriptionElement.length) $pageDescriptionElement.remove();
  }
}

function set_empty_component_message(dataRows, table_id = '*') {
  //decides, based on presence of record, to display table or getting started info

  if (dataRows == 0) {
    if ($('.table-parent-div').length) {
      $(table_id).find('.table-parent-div').hide();
      $('#wizard_submissions_label').hide();
      $('#manifest_submissions_label').hide();
    }

    if ($('.page-welcome-message').length) {
      $(table_id).find('.page-welcome-message').show();
      $('.component-legend[data-template!="true"]').hide();
    }
  } else {
    if ($('.table-parent-div').length) {
      $(table_id).find('.table-parent-div').show();
      $('#wizard_submissions_label').show();
      $('#manifest_submissions_label').show();
    }

    if ($('.page-welcome-message').length) {
      $(table_id).find('.page-welcome-message').hide();
    }

    $('.component-legend[data-template!="true"]').show();
  }
}

function place_task_buttons(componentMeta) {
  //place custom buttons on table
  var is_custom_buttons_needed = false;

  var customButtons = $('<span/>', {
    style: 'padding-left: 15px;',
    class: 'copo-table-cbuttons',
  });

  if (componentMeta.recordActions.length) {
    componentMeta.recordActions.forEach(function (item) {
      button_str = record_action_button_def[item].template;
      var actionBTN = $(button_str);
      /*
      var actionBTN = $('.record-action-templates')
        .find('.' + item)
        .clone();
      */
      actionBTN.removeClass(item);
      actionBTN.attr('data-table', componentMeta.tableID);
      addRepositoryFilesToButton(actionBTN);
      customButtons.append(actionBTN);
    });
    is_custom_buttons_needed = true;
  }

  component = componentMeta.component;
  if (component.indexOf('#') > -1) {
    //if component has subcomponent, then use the subcomponent name
    component = component.substring(component.lastIndexOf('#') + 1);
  }
  if (
    component == 'study' &&
    typeof componentMeta.submission_repository != 'undefined' &&
    componentMeta.submission_repository != null &&
    componentMeta.submission_repository.length
  ) {
    componentMeta.submission_repository.forEach(function (item) {
      button_types = ['submit', 'publish'];
      button_types.forEach(function (button_type) {
        action_button_name = button_type + '_singlecell_single_' + item;
        // Do not show buttons that are already within the component's `recordActions` buttons
        if (componentMeta.recordActions.includes(action_button_name)) return;

        if (action_button_name in record_action_button_def) {
          button_str = record_action_button_def[action_button_name].template;
          var actionBTN = $(button_str);
          //actionBTN.removeClass(item);
          actionBTN.attr('data-table', componentMeta.tableID);
          addRepositoryFilesToButton(actionBTN);
          customButtons.append(actionBTN);
          is_custom_buttons_needed = true;
        }
      });
    });
  }

  $('.components_custom_templates')
    .find('.record-action-custom-template')
    .each(function () {
      var actionBTN = $(this).clone();
      actionBTN.removeClass('record-action-custom-template');
      customButtons.append(actionBTN);
      is_custom_buttons_needed = true;
    });

  if (is_custom_buttons_needed) {
    var table = $('#' + componentMeta.tableID).DataTable();
    $(table.buttons().container()).append(customButtons);
    refresh_tool_tips();
    //table action buttons
    do_table_buttons_events();

    // Toggle action button visibility on row select/deselect
    table.on('select deselect', function () {
      var selectedCount = table.rows({ selected: true }).count();
      if (selectedCount > 0) {
        customButtons.addClass('has-selection');
      } else {
        customButtons.removeClass('has-selection');
      }
    });
  }
}

function do_crud_action_feedback(meta) {
  // Route all CRUD feedback through the unified submission activity log
  // instead of cloning Bootstrap alert boxes into the sidebar.
  var statusMap = {
    success: 'success',
    green: 'success',
    positive: 'success',
    error: 'error',
    red: 'error',
    danger: 'error',
    negative: 'error',
    warning: 'warning',
  };
  var alertType = statusMap[meta.status] || 'info';
  // Ensure the sidebar shows the info tab and route to the log pane.
  trigger_global_notification();
  displayAlert(alertType, meta.message);
}

function format_feedback_message(message, messageClass, messageTitle) {
  let feedback =
    '<div class="ui small ' +
    messageClass +
    ' message">\n' +
    '  <i class="close icon"></i>\n' +
    '  <div class="header">\n' +
    '    ' +
    messageTitle +
    '\n' +
    '  </div>\n' +
    '  <div class="webpop-content-div copo-alert-message" style="margin-top: 10px;">' +
    message +
    '</div>\n' +
    '</div>';

  return feedback;
}

function do_table_buttons_events() {
  //attaches events to table buttons

  $(document)
    .off('click', '.copo-dt')
    .on('click', '.copo-dt', function (event) {
      event.preventDefault();

      $('.copo-dt').webuiPopover('destroy');

      var elem = $(this);
      var task = elem.attr('data-action').toLowerCase(); //action to be performed e.g., 'Edit', 'Delete'
      var tableID = elem.attr('data-table'); //get target table
      var btntype = elem.attr('data-btntype'); //type of button: single, multi, all
      var title = elem.find('.action-label').html();
      var message = elem.attr('data-error-message');

      if (!title) {
        title = 'Record action';
      }

      if (!message) {
        message = 'No records selected for ' + title + ' action';
      }

      //validate event before passing to handler
      var table = $('#' + tableID).DataTable();
      var selectedRows = table
        .rows({
          selected: true,
        })
        .count(); //number of rows selected

      var triggerEvent = true;

      //do button type validation based on the number of records selected
      if (btntype == 'single' || btntype == 'multi') {
        if (selectedRows == 0) {
          triggerEvent = false;
        } else if (selectedRows > 1 && btntype == 'single') {
          //sort out 'single record buttons'
          triggerEvent = false;
        }
      }

      if (triggerEvent) {
        //trigger button event, else deal with error
        var event = jQuery.Event('addbuttonevents');
        event.tableID = tableID;
        event.task = task;
        event.title = title;
        $('body').trigger(event);
      } else {
        //alert user
        button_event_alert(title, message);
      }
    });
}

function do_table_buttons_events_server_side(component) {
  //attaches events to table buttons - server-side processing version to function with similar name

  $(document)
    .off('click', '.copo-dt')
    .on('click', '.copo-dt', function (event) {
      event.preventDefault();

      $('.copo-dt').webuiPopover('destroy');

      var elem = $(this);
      var task = elem.attr('data-action').toLowerCase(); //action to be performed e.g., 'Edit', 'Delete'
      var tableID = elem.attr('data-table'); //get target table
      var btntype = elem.attr('data-btntype'); //type of button: single, multi, all
      var title = elem.find('.action-label').html();
      var message = elem.attr('data-error-message');

      if (!title) {
        title = 'Record action';
      }

      if (!message) {
        message = 'No records selected for ' + title + ' action';
      }

      //validate event before passing to handler
      var selectedRows = server_side_select[component].length;

      var triggerEvent = true;

      //do button type validation based on the number of records selected
      if (btntype == 'single' || btntype == 'multi') {
        if (selectedRows == 0) {
          triggerEvent = false;
        } else if (selectedRows > 1 && btntype == 'single') {
          //sort out 'single record buttons'
          triggerEvent = false;
        }
      }

      if (triggerEvent) {
        //trigger button event, else deal with error
        var event = jQuery.Event('addbuttonevents');
        event.tableID = tableID;
        event.task = task;
        event.title = title;
        $('body').trigger(event);
      } else {
        //alert user
        button_event_alert(title, message);
      }
    });
}

function button_event_alert(title, message) {
  BootstrapDialog.show({
    title: title,
    message: message,
    cssClass: 'copo-modal3',
    closable: false,
    animate: true,
    type: BootstrapDialog.TYPE_WARNING,
    buttons: [
      {
        label: 'OK',
        cssClass: 'tiny ui basic orange button',
        action: function (dialogRef) {
          dialogRef.close();
        },
      },
    ],
  });
}

function getAlertElement(htmlId) {
  // Return an empty jQuery object if there's no html ID
  if (!htmlId) {
    return { $el: $(), inModal: false };
  }

  // Determine if it's a modal element or a page element
  const $modalElement = $('.modal-dialog:visible').find(`#${htmlId}`);
  if ($modalElement.length) {
    return { $el: $modalElement, inModal: true };
  }

  const $pageElement = $('.copo-sidebar').find(`#${htmlId}`);
  if ($pageElement.length) {
    return { $el: $pageElement, inModal: false };
  }

  return { $el: $(), inModal: false };
}

function showFormErrors(xhr, $alertElement) {
  // `showFormErrors` reads messages from JSON for the popup 
  // and puts errors into the form's alert element.
  // It expects a JSON response body of { message, errors } and
  // falls back to the raw response text for responses in 
  // other formats.
  const response = xhr.responseJSON || {};

  if (response.errors && $alertElement.length) {
    $alertElement
      .html(response.errors)
      .removeClass(Object.values(alertClassMap).join(' '))
      .addClass(alertClassMap.error)
      .fadeIn(50);
  }
  return response.message || xhr.responseText;
}

// Activity log palettes — keyed by alert type. 'fg' is the default/no-type colour.
const ACTIVITY_LOG_THEMES = {
  dark: {
    bg: '#111',
    fg: '#ddd',
    error: '#ff6b6b',
    danger: '#ff6b6b',
    warning: '#e0b060',
    success: '#7bd88f',
    info: '#7aa7ff',
    progress: '#9aa',
  },
  light: {
    bg: '#f5f6f9',
    fg: '#2a2e36',
    error: '#b8362a',
    danger: '#b8362a',
    warning: '#9a6a00',
    success: '#2a8a4a',
    info: '#2a5fb0',
    progress: '#5a6470',
  },
};
const _activityPalette = () =>
  ACTIVITY_LOG_THEMES[
    document.documentElement.getAttribute('data-theme') === 'dark'
      ? 'dark'
      : 'light'
  ];
const _setImp = (el, prop, val) => el.style.setProperty(prop, val, 'important');

function _repaintActivityLog() {
  const log = document.getElementById('submission-activity-log');
  if (!log) return;
  const p = _activityPalette();
  _setImp(log, 'background', p.bg);
  _setImp(log, 'color', p.fg);
  log
    .querySelectorAll(':scope > div')
    .forEach((line) =>
      _setImp(line, 'color', p[line.getAttribute('data-alert-type')] || p.fg)
    );
}

// One-shot observer: recolour the log live when the theme toggles.
if (!document.documentElement._activityLogThemeWatcher) {
  const obs = new MutationObserver(_repaintActivityLog);
  obs.observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['data-theme'],
  });
  document.documentElement._activityLogThemeWatcher = obs;
}

// Alert messages include a formatting markup like <br>, <strong>
// and Semantic UI icons
// (e.g. <i class='material-symbols-outlined icon pcomponent-material-icon blue no-click'>folder_open</i>)
// to render them as HTML.
//
// The allowed list, `_ALERT_ALLOWED_TAGS` below, facilitates this. Any other
// elements like script or style-like ones, are dropped with their
// content so that they are unwrapped to their text only.
// Attributes like 'class', 'title' and 'href' are okay.
//
const _ALERT_ALLOWED_TAGS = new Set([
  'A',
  'B',
  'BR',
  'CODE',
  'DIV',
  'EM',
  'I',
  'LI',
  'OL',
  'P',
  'SPAN',
  'STRONG',
  'U',
  'UL',
]);
const _ALERT_DROPPED_TAGS = new Set([
  'SCRIPT',
  'STYLE',
  'IFRAME',
  'OBJECT',
  'EMBED',
  'TEMPLATE',
  'NOSCRIPT',
  'SVG',
  'MATH',
]);
const _ALERT_SAFE_HREF = /^(https?:|mailto:|\/|#)/i;

function _sanitiseAlertNodes(srcParent, destParent) {
  srcParent.childNodes.forEach((node) => {
    if (node.nodeType === Node.TEXT_NODE) {
      destParent.appendChild(document.createTextNode(node.nodeValue));
      return;
    }
    if (
      node.nodeType !== Node.ELEMENT_NODE ||
      _ALERT_DROPPED_TAGS.has(node.tagName)
    )
      return;

    if (!_ALERT_ALLOWED_TAGS.has(node.tagName)) {
      _sanitiseAlertNodes(node, destParent); // Unwrap to keep the children only
      return;
    }
    const el = document.createElement(node.tagName.toLowerCase());
    ['class', 'title'].forEach((attr) => {
      if (node.hasAttribute(attr))
        el.setAttribute(attr, node.getAttribute(attr));
    });
    if (node.tagName === 'A') {
      const href = (node.getAttribute('href') || '').trim();
      if (_ALERT_SAFE_HREF.test(href)) {
        el.setAttribute('href', href);
        el.setAttribute('target', '_blank');
        el.setAttribute('rel', 'noopener noreferrer');
      }
    }
    _sanitiseAlertNodes(node, el);
    destParent.appendChild(el);
  });
}

function _alertMessageToFragment(message) {
  const parsed = new DOMParser().parseFromString(String(message), 'text/html');
  const fragment = document.createDocumentFragment();
  _sanitiseAlertNodes(parsed.body, fragment);
  return fragment;
}

function displayAlert(alertType, alertMessage, opts) {
  // alertType:  'success', 'warning', 'info', 'danger'/'error', 'progress'
  // opts.lineId: if provided, update that log line in place (used for progress bars)
  const $infoPanel = $('.copo-sidebar-info').find('.panel-body');
  if (!$infoPanel.length) return;

  $('.copo-sidebar-tabs a[href="#copo-sidebar-info"]').tab('show');
  if (!$infoPanel.hasClass('in')) $infoPanel.addClass('in');

  // Strip legacy boxed alerts from both panels.
  const $panels = $infoPanel.add('#page_alert_panel');
  $panels
    .find(
      '.alert.alert-dismissable, .alert.alert-dismissible, .copo-alert-message, .page-notifications-node'
    )
    .remove();

  const palette = _activityPalette();

  // Lazily create the single log pane (monospace stream, no boxes).
  let $log = $panels.find('#submission-activity-log').first();
  if (!$log.length) {
    $log = $('<div id="submission-activity-log"/>').css({
      background: palette.bg,
      color: palette.fg,
      padding: '8px 10px',
      margin: '6px 0',
      border: '1px solid #333',
      borderRadius: '4px',
      maxHeight: '320px',
      overflowY: 'auto',
      overflowX: 'hidden',
      fontFamily: 'ui-monospace,Menlo,Consolas,monospace',
      fontSize: '12px',
      lineHeight: '1.4',
      whiteSpace: 'pre-wrap',
      wordBreak: 'break-all',
    });
    ($('#page_alert_panel').length
      ? $('#page_alert_panel')
      : $infoPanel
    ).prepend($log);
  }

  const lineId = opts && opts.lineId;
  let $line = lineId ? $log.find('#' + lineId) : $();
  if (!$line.length) {
    $line = $('<div/>');
    if (lineId) $line.attr('id', lineId);
    $log.append($line);
  }
  $line.attr('data-alert-type', alertType || '');
  // setProperty('important') so per-line colour beats dark-theme's .panel-body !important rule.
  _setImp($line[0], 'color', palette[alertType] || palette.fg);
  $line
    .empty()
    .append(document.createTextNode(new Date().toLocaleTimeString() + ' '))
    .append(_alertMessageToFragment(alertMessage));
  $log.scrollTop($log[0].scrollHeight);

  // Toggle sidebar visibility to show it since content was added
  toggleSidebarInfoVisibility();

  // Adjust margin spacing
  $('.component-legend, .other-projects-accessions-filter-checkboxes').css(
    'margin-top',
    '0'
  );
}

function deselect_records(tableID) {
  var table = $('#' + tableID).DataTable();
  table.rows().deselect();
  $('#' + tableID)
    .closest('.dataTables_wrapper')
    .find('.copo-table-cbuttons')
    .removeClass('has-selection');
}

function do_render_server_side_table(componentMeta) {
  //use this function for server-side processing of large tables

  try {
    componentMeta.table_columns = JSON.parse($('#table_columns').val());
  } catch (err) {}

  var tableID = componentMeta.tableID;
  var component = componentMeta.component;

  var columnDefs = [];

  //add special formatting here for datafile name column to break on length file names

  if (component == 'datafile') {
    var target = -1;
    for (var i = 0; i < componentMeta.table_columns.length; ++i) {
      if (componentMeta.table_columns[i].data == 'name') {
        columnDefs.push({
          render: function (data, type, full, meta) {
            return (
              "<div style='word-wrap: break-word; width:400px;'>" +
              data +
              '</div>'
            );
          },
          targets: i,
        });

        break;
      }
    }
  }

  var table = null;

  if ($.fn.dataTable.isDataTable('#' + tableID)) {
    // get table instance
    table = $('#' + tableID).DataTable();
  }

  if (table) {
    //if table instance already exists, refresh
    table.draw();
  } else {
    server_side_select[component] = [];

    table = $('#' + tableID).DataTable({
      paging: true,
      processing: true,
      serverSide: true,
      searchDelay: 850,
      columns: componentMeta.table_columns,
      ajax: {
        url: copoVisualsURL,
        type: 'POST',
        headers: {
          'X-CSRFToken': csrftoken,
        },
        data: {
          task: 'server_side_table_data',
          component: component,
        },
        dataFilter: function (data) {
          var json = jQuery.parseJSON(data);
          json.recordsTotal = json.records_total;
          json.recordsFiltered = json.records_filtered;
          json.data = json.data_set;

          return JSON.stringify(json); // return JSON string
        },
      },
      rowCallback: function (row, data) {
        if ($.inArray(data.DT_RowId, server_side_select[component]) !== -1) {
          $(row).addClass('selected');
        }
      },
      createdRow: function (row, data, index) {
        $(row).addClass('draggable_tr');
      },
      fnDrawCallback: function () {
        refresh_tool_tips();
        var event = jQuery.Event('posttablerefresh'); //individual components can trap and handle this event as they so wish
        event.tableID = tableID;
        $('body').trigger(event);

        if (server_side_select[component].length > 0) {
          var message =
            server_side_select[component].length + ' records selected';
          if (server_side_select[component].length == 1) {
            message = server_side_select[component].length + ' record selected';
          }
          $('#' + tableID + '_info').append(
            "<span class='select-item select-item-1'>" + message + '</span>'
          );
        }
      },
      buttons: [
        {
          text: 'Select visible records',
          action: function (e, dt, node, config) {
            //remove custom select info
            $('#' + tableID + '_info')
              .find('.select-item-1')
              .remove();

            dt.rows().select();
            var selectedRows = table.rows('.selected').ids().toArray();

            for (var i = 0; i < selectedRows.length; ++i) {
              var index = $.inArray(
                selectedRows[i],
                server_side_select[component]
              );

              if (index === -1) {
                server_side_select[component].push(selectedRows[i]);
              }
            }

            $('#' + tableID + '_info')
              .find('.select-row-message')
              .html(server_side_select[component].length + ' records selected');
          },
          attr: {
            'data-tour-id': 'select_visible_button',
          },
        },
        {
          text: 'Clear selection',
          action: function (e, dt, node, config) {
            dt.rows().deselect();
            server_side_select[component] = [];
            $('#' + tableID + '_info')
              .find('.select-item-1')
              .remove();
          },
          attr: {
            'data-tour-id': 'clear_selection_button',
          },
        },
      ],
      columnDefs: columnDefs,
      language: {
        select: {
          rows: {
            _: "<span class='select-row-message'>%d records selected</span>",
            0: '',
            1: '%d record selected',
          },
        },
        processing: "<div class='copo-i-loader'></div>",
      },
      /* 'dom' results in:
      <div>
        {Buttons}
        {filter}
        {processing}
      </div>
      <div class="row info-rw">
        {information}
      </div>
      <div>
        {table}
      </div>
      <div class="row dataTables-controls-row">
        <div class="col-sm-4">
          {length}
        </div>
        <div class="col-sm-8">
          {pagination}
        </div>
      </div>
      <div class="clear"></div>
      */
      dom: 'Bfr<"row"><"row info-rw" i>t<"row dataTables-controls-row"<"col-sm-4" l><"col-sm-8 text-right" p>><"clear">',
    });

    table
      .buttons()
      .nodes()
      .each(function (value) {
        $(this).removeClass('btn btn-default').addClass('tiny ui button');
      });

    place_task_buttons(componentMeta); //this will place custom buttons on the table for executing tasks on records
    do_table_buttons_events_server_side(component);

    table.on('click', 'tr >td', function () {
      // Do not select columns with any of these classes
      var classList = [
        'annotate-datafile',
        'summary-details-control',
        'detail-hover-message',
      ];
      var foundClass = false;

      var tdList = this.className.split(' ');

      for (var i = 0; i < tdList.length; ++i) {
        if ($.inArray(tdList[i], classList) > -1) {
          foundClass = true;
          break;
        }
      }

      if (foundClass) {
        return false;
      }

      var elem = $(this).closest('tr');

      var id = elem.attr('id');
      var index = $.inArray(id, server_side_select[component]);

      if (index === -1) {
        server_side_select[component].push(id);
      } else {
        server_side_select[component].splice(index, 1);
      }

      elem.toggleClass('selected');

      // Toggle action button visibility based on selection
      var $cbuttons = $('#' + tableID)
        .closest('.dataTables_wrapper')
        .find('.copo-table-cbuttons');
      if (server_side_select[component].length > 0) {
        $cbuttons.addClass('has-selection');
      } else {
        $cbuttons.removeClass('has-selection');
      }

      //selected message
      $('#' + tableID + '_info')
        .find('.select-item-1')
        .remove();
      var message = '';

      if ($('#' + tableID + '_info').find('.select-row-message').length) {
        if (server_side_select[component].length > 0) {
          message = server_side_select[component].length + ' records selected';
          if (server_side_select[component].length == 1) {
            message = server_side_select[component].length + ' record selected';
          }

          $('#' + tableID + '_info')
            .find('.select-row-message')
            .html(message);
        } else {
          $('#' + tableID + '_info')
            .find('.select-row-message')
            .html('');
        }
      } else {
        if (server_side_select[component].length > 0) {
          message = server_side_select[component].length + ' records selected';
          if (server_side_select[component].length == 1) {
            message = server_side_select[component].length + ' record selected';
          }
          $('#' + tableID + '_info').append(
            "<span class='select-item select-item-1'>" + message + '</span>'
          );
        }
      }
    });
  }

  let table_wrapper = $('#' + tableID + '_wrapper');

  table_wrapper
    .find('.dataTables_filter')
    .find('label')
    .css({ padding: '10px 0' })
    .find('input')
    .removeClass('input-sm')
    .attr('placeholder', 'Search ' + componentMeta.title)
    .attr('size', 30);

  // Add 'tour-id' attribute to the table wrapper
  table_wrapper
    .find('.dataTables_scroll')
    .attr('data-tour-id', 'component_table component_table_with_accessions');

  //handle event for table details
  $('#' + tableID + ' tbody')
    .off('click', 'td.summary-details-control')
    .on('click', 'td.summary-details-control', function (event) {
      event.preventDefault();

      var event = jQuery.Event('posttablerefresh'); //individual components can trap and handle this event as they so wish
      event.tableID = tableID;
      $('body').trigger(event);

      var tr = $(this).closest('tr');
      var row = table.row(tr);
      tr.addClass('showing');

      if (row.child.isShown()) {
        // This row is already open - close it
        row.child('');
        row.child.hide();
        tr.removeClass('showing');
        tr.removeClass('shown');
      } else {
        $.ajax({
          url: copoVisualsURL,
          type: 'POST',
          headers: {
            'X-CSRFToken': csrftoken,
          },
          data: {
            task: 'attributes_display',
            component: componentMeta.component,
            target_id: row.data().record_id,
          },
          success: function (data) {
            if (data.component_attributes.columns) {
              // expand row

              var contentHtml = $('<table/>', {
                cellspacing: '0',
                border: '0',
                class:
                  'ui compact definition selectable celled table summary-details-table',
              });

              // Create <tbody> inside contentHtml
              var tbody = $('<tbody/>').appendTo(contentHtml);

              for (
                var i = 0;
                i < data.component_attributes.columns.length;
                ++i
              ) {
                var colVal = data.component_attributes.columns[i];

                var colTR = $('<tr/>');
                // contentHtml.append(colTR);
                tbody.append(colTR); // Append tr to tbody

                colTR
                  .append($('<td/>').append(colVal.title))
                  .append(
                    $('<td/>').append(
                      "<div style='width:300px; word-wrap: break-word;'>" +
                        (data.component_attributes.data_set[colVal.data] ||
                          '') +
                        '</div>'
                    )
                  );
              }

              // row.child($('<div></div>').append(contentHtml).html()).show();
              row.child($('<div></div>').append(contentHtml)).show();
              tr.removeClass('showing');
              tr.addClass('shown');
            }
          },
          error: function () {
            alert("Couldn't retrieve " + component + ' attributes!');
            return '';
          },
        });
      }
    });

  //handle event for annotation of of datafile
  $('#' + tableID + ' tbody')
    .off('click', 'td.annotate-datafile')
    .on('click', 'td.annotate-datafile', function (event) {
      event.preventDefault();

      var tr = $(this).closest('tr');
      var record_id = tr.attr('id');
      record_id = record_id.split('row_').slice(-1)[0];
      var loc = $('#file_annotate_url').val().replace('999', record_id);
      window.location.replace(loc);
    });
} //end of func

function setRepositoryFiles(repositoryFiles) {
  window.repositoryFiles = repositoryFiles || {};
  renderRepositoryFilesLists();

  // Update the tooltips of submit buttons
  $('.submit-btn[data-action]').each(function () {
    const $button = $(this);
    addRepositoryFilesToButton($button);
    // Semantic UI keeps a popup's content from when it was set up
    if ($button.data('module-popup')) {
      $button.popup('destroy').popup();
    }
  });
}

function addRepositoryFilesToButton($button) {
  // Add the data files that a submit button's 
  // repository receives to its tooltip.
  const action = $button.attr('data-action') || '';
  if (!action.startsWith('submit_')) return;

  // Semantic UI moves the `title` into the popup so keep the original
  if ($button.attr('data-button-title') === undefined) {
    $button.attr('data-button-title', $button.attr('title') || '');
  }
  const title = $button.attr('data-button-title');

  const match = Object.entries(window.repositoryFiles || {}).find(
    ([repository]) => action.endsWith(`_${repository}`)
  );
  if (!match) {
    $button.removeAttr('data-html');
    return;
  }

  const files = match[1].files.map(escapeRepositoryFilesText).join(', ');
  $button.attr(
    'data-html',
    `${escapeRepositoryFilesText(title)}<br><br><strong>Data files:</strong> ${files}`
  );
}

function escapeRepositoryFilesText(text) {
  return $('<div>').text(text).html();
}

function renderRepositoryFilesLists() {
  // Fill each element that has a `data-repository-files-list` attribute
  const items = Object.values(window.repositoryFiles || {}).map(
    (repository) =>
      `<li>For <strong>${escapeRepositoryFilesText(repository.label)}</strong>: ` +
      `${repository.files.map(escapeRepositoryFilesText).join(', ')}</li>`
  );

  $('[data-repository-files-list]').each(function () {
    $(this).html(items.join(''));
    this.hidden = items.length === 0;
  });
}

function renderRepositoryFilesNote(repository) {
  // Display the data files that will be deposited to the `repository`, 
  // followed by the data files that will be deposited separately 
  // to the other repositories.
  const filesByRepository = window.repositoryFiles || {};
  if (!filesByRepository[repository]) return '';

  const renderList = (files) =>
    `<ul>${files.map((file) => `<li>${escapeRepositoryFilesText(file)}</li>`).join('')}</ul>`;

  const current = filesByRepository[repository];
  let note =
    `<p>Data files that will be submitted to <strong>${escapeRepositoryFilesText(current.label)}</strong>:</p>` +
    renderList(current.files);

  Object.entries(filesByRepository).forEach(([otherRepository, other]) => {
    if (otherRepository === repository) return;
    note +=
      `<p>Data files that will be submitted separately to <strong>${escapeRepositoryFilesText(other.label)}</strong>:</p>` +
      renderList(other.files);
  });
  return note;
}

function do_render_component_table_tabs(
  data,
  componentMeta,
  columnDefs = null
) {
  var tab_content = $('#' + componentMeta.component + '_data_tab_content');
  var tabs = $('#' + componentMeta.component + '_data_tabs');

  // Data file fields that each repository will receive
  setRepositoryFiles(data.table_data.repository_files);

  is_empty = true;
  for (var i = 0; i < data.table_data.components.length; ++i) {
    var component = data.table_data.components[i];
    var tableTitle = component.replace(/_/g, ' ').toUpperCase();
    var dataSet = data.table_data.dataSet[component];
    var submission_repository = null;
    if (typeof data.table_data.submission_repository != 'undefined')
      submission_repository = data.table_data.submission_repository[component];

    if (typeof dataSet == 'undefined') {
      dataSet = [];
      continue;
    } else if (dataSet.length > 0 && is_empty) {
      is_empty = false;
      tab_content.empty();
      tabs.empty();
    }

    li = $('<li/>').addClass('nav-item');

    a = $('<a/>')
      .addClass('nav-link')
      .attr('id', component + '_data_tab')
      .attr('data-toggle', 'tab')
      .attr('href', '#' + component + '_data')
      .attr('role', 'tab')
      .attr('aria-controls', component + '_data')
      .attr('aria-selected', 'false')
      .html(component.replace(/_/g, ' ').toUpperCase());

    li.append(a);
    tabs.append(li);

    table_name = componentMeta.tableID + '_' + component;
    div = $('<div/>')
      .addClass('tab-pane')
      .addClass('fade')
      //.addClass('table-parent-div')
      .attr('id', component + '_data')
      .attr('role', 'tabpanel')
      .attr('aria-labelledby', component + '_data_tab');

    table = $('<table/>')
      .attr('id', table_name)
      .attr('width', '100%')
      .attr('cellspacing', '0')
      .addClass('ui')
      .addClass('celled')
      .addClass('table')
      .addClass('hover')
      .addClass('copo-noborders-table');
    div.append(table);
    tab_content.append(div);

    if (i == 0) {
      li.addClass('active');
      div.addClass('active in');
    }

    var tableID = table_name;
    var cols = data.table_data.columns[component];
    /*
    for (var j = 0; j < cols.length; ++j) {
      if (cols[j].render != undefined )
         cols[j].render = eval(cols[j].render); //convert string to function
         cols[j].orderable = false; //make all columns orderable by default
    }
    */

    tab_data = { table_data: { dataSet: dataSet, columns: cols } };
    new_componentMeta = { ...componentMeta };
    new_componentMeta['tableID'] = tableID;
    new_componentMeta['component'] = componentMeta.component + '#' + component;
    new_componentMeta['title'] = tableTitle;
    new_componentMeta['submission_repository'] = submission_repository;
    do_render_component_table(tab_data, new_componentMeta, columnDefs);
  }

  if (is_empty) {
    set_empty_component_message(0);
  }

  $('a[data-toggle="tab"]').on('shown.bs.tab', function (e) {
    active_tab = $(e.target).attr('aria-controls');
    table = $('#' + active_tab)
      .find('table')
      .DataTable();
    table.columns.adjust().draw();
  });
}

function do_render_component_table(data, componentMeta, columnDefs = null) {
  var tableID = componentMeta.tableID;
  var dataSet = data.table_data.dataSet;
  var cols = data.table_data.columns;

  for (var j = 0; j < cols.length; ++j) {
    if (typeof cols[j].render != 'undefined' && cols[j].render != '') {
      cols[j].render = eval(cols[j].render); //convert string to function
      //cols[j].orderable = false; //make all columns orderable by default
    }
  }

  set_empty_component_message(dataSet.length); //display empty component message when there's no record

  if (dataSet.length === 0) {
    return false;
  }

  local_columnDefs = [
    {
      targets: '_all',
      createdCell: function (td, cellData, rowData, row, col) {
        if (cellData == '') {
          $(td).addClass('cell-no-content');
        }
      },
    },
  ];

  if (columnDefs) {
    local_columnDefs = local_columnDefs.concat(columnDefs);
  }

  //set data
  var table = null;

  if ($.fn.dataTable.isDataTable('#' + tableID)) {
    //if table instance already exists, then do refresh
    table = $('#' + tableID).DataTable();
    table.columns.adjust().draw();
  }

  if (table) {
    //clear old, set new data
    table.rows().deselect();
    table.clear().draw();
    table.rows.add(dataSet);
    table.columns.adjust().draw();
    table.search('').columns().search('').draw();
  } else {
    table = $('#' + tableID).DataTable({
      data: dataSet,
      select: true,
      searchHighlight: true,
      fixedHeader: true,
      ordering: true,
      lengthChange: true,
      scrollX: true,
      scrollY: 'auto', // Adjust height to the content dynamically
      buttons: [
        {
          extend: 'selectAll',
          text: 'Select all',
          attr: {
            'data-tour-id': 'select_all_button',
          },
        },
        {
          text: 'Select filtered',
          action: function (e, dt, node, config) {
            var filteredRows = dt.rows({ order: 'index', search: 'applied' });
            if (filteredRows.count() > 0) {
              dt.rows().deselect();
              filteredRows.select();
            }
          },
          attr: {
            'data-tour-id': 'select_filtered_button',
          },
        },
        {
          extend: 'selectNone',
          text: 'Clear selection',
          attr: {
            'data-tour-id': 'clear_selection_button',
          },
        },
        {
          extend: 'csv',
          text: 'Export CSV',
          title: null,
          filename: 'copo_' + String(tableID) + '_data',
          attr: {
            'data-tour-id': 'export_csv_button',
          },
        },
      ],
      language: {
        info: 'Showing _START_ to _END_ of _TOTAL_ records',
        search: ' ',
        lengthMenu: 'show _MENU_ records',
        select: {
          rows: {
            _: '%d records selected',
            0: 'Click a row to select it',
            1: '%d record selected',
          },
        },
        buttons: {
          selectAll: 'Select all',
          selectNone: 'Clear selection',
        },
      },
      order: [],
      //order: [[1, 'asc']],
      columns: cols,
      fnDrawCallback: function () {
        refresh_tool_tips();
        var event = jQuery.Event('posttablerefresh'); //individual components can trap and handle this event as they so wish
        event.tableID = tableID;
        $('body').trigger(event);
      },
      fnRowCallback: function (nRow, aData, iDisplayIndex, iDisplayIndexFull) {
        $(nRow)
          .children()
          .each(function (index, td) {
            if (index > 0) {
              if (td.innerText === 'NA') {
                $(td).addClass('na_colour');
              } else if (td.innerText === '') {
                $(td).addClass('empty_colour');
              }
            }
          });
      },
      columnDefs: columnDefs,
      createdRow: function (row, data, index) {
        //add class to row for ease of selection later
        var recordId = index;
        try {
          recordId = data.record_id;
        } catch (err) {}

        $(row).addClass(tableID + recordId);
        var event = jQuery.Event(
          'postcreatedrow',
          (row = row),
          (data = data),
          (index = index)
        ); //individual components can trap and handle this event as they so wish
        $('body').trigger(event);
      },
      /* 'dom' results in:
      <div>
        {Buttons}
        {filter}
        {processing}
      </div>
      <div class="row info-rw">
        {information}
      </div>
      <div>
        {table}
      </div>
      <div class="row dataTables-controls-row">
        <div class="col-sm-4">
          {length}
        </div>
        <div class="col-sm-8">
          {pagination}
        </div>
      </div>
      <div class="clear"></div>
      */
      dom: 'Bfr<"row"><"row info-rw" i>t<"row dataTables-controls-row"<"col-sm-4" l><"col-sm-8 text-right" p>><"clear">',
    });

    table
      .buttons()
      .nodes()
      .each(function (value) {
        $(this).removeClass('btn btn-default').addClass('tiny ui basic button');
      });

    place_task_buttons(componentMeta); //this will place custom buttons on the table for executing tasks on records

    // Align table column headings with table body
    table.columns.adjust().draw();
  }

  let table_wrapper = $('#' + tableID + '_wrapper');

  table_wrapper
    .find('.dataTables_filter')
    .find('label')
    .css({ padding: '10px 0' })
    .find('input')
    .removeClass('input-sm')
    .attr('placeholder', 'Search ' + componentMeta.title)
    .attr('size', 30);

  // Add 'tour-id' attribute to the table wrapper
  table_wrapper
    .find('.dataTables_scroll')
    .attr('data-tour-id', 'component_table component_table_with_accessions');

  // Handle event for table details
  $('#' + tableID + ' tbody')
    .off('click', 'td.summary-details-control')
    .on('click', 'td.summary-details-control', function (event) {
      event.preventDefault();

      var event = jQuery.Event('posttablerefresh'); // Individual components can trap and handle this event as they so wish
      event.tableID = tableID;
      $('body').trigger(event);

      var tr = $(this).closest('tr');
      var row = table.row(tr);
      tr.addClass('showing');

      if (row.child.isShown()) {
        // This row is already open - close it
        row.child('');
        row.child.hide();
        tr.removeClass('showing');
        tr.removeClass('shown');
      } else {
        component = componentMeta.component;
        idx = component.indexOf('#');
        if (idx > -1) {
          component = component.substring(0, idx);
          subcomponent = componentMeta.component.substring(idx + 1);
        } else {
          component = componentMeta.component;
          subcomponent = '';
        }
        $.ajax({
          url: copoVisualsURL,
          type: 'POST',
          headers: {
            'X-CSRFToken': csrftoken,
          },
          data: {
            task: 'attributes_display',
            component: component,
            subcomponent: subcomponent,
            target_id: row.data().record_id,
          },
          success: function (data) {
            if (data.component_attributes.columns) {
              // expand row

              var contentHtml = $('<table/>', {
                // cellpadding: "5",
                cellspacing: '0',
                border: '0',
                class: 'summary-details-table',
                // style: "padding-left:50px;"
              });

              for (
                var i = 0;
                i < data.component_attributes.columns.length;
                ++i
              ) {
                var colVal = data.component_attributes.columns[i];

                var colTR = $('<tr/>');
                contentHtml.append(colTR);

                colTR
                  .append($('<td/>').append(colVal.title))
                  .append(
                    $('<td/>').append(
                      data.component_attributes.data_set[colVal.data] || ''
                    )
                  );
              }

              row.child($('<div></div>').append(contentHtml).html()).show();
              tr.removeClass('showing');
              tr.addClass('shown');
            }
          },
          error: function () {
            alert("Couldn't retrieve " + component + ' attributes!');
            return '';
          },
        });
      }
    });
} //end of func

function load_records(componentMeta, args_dict, columnDefs = null) {
  var csrftoken = $.cookie('csrftoken');

  // Show spinner while waiting for data
  var tableLoader = null;
  if ($('#component_table_loader').length) {
    tableLoader = $('<div class="copo-i-loader"></div>');
    $('#component_table_loader').append(tableLoader);
  }

  // Merge any caller-supplied params, then add required task fields
  var post_data = {};
  if (args_dict != null) {
    post_data = args_dict;
  }
  post_data['task'] = 'table_data';
  post_data['component'] = componentMeta.component;

  $.ajax({
    url: copoVisualsURL,
    type: 'POST',
    headers: {
      'X-CSRFToken': csrftoken,
    },
    data: post_data,

    error: function () {
      alert("Couldn't retrieve " + componentMeta.component + ' data!');
    },
  }).done(function (data) {
    // Multi-component response → tabbed layout; otherwise a single flat table
    if (
      typeof data.table_data != 'undefined' &&
      typeof data.table_data.components != 'undefined'
    ) {
      do_render_component_table_tabs(data, componentMeta, columnDefs);
    } else {
      do_render_component_table(data, componentMeta, columnDefs);
    }
    if (tableLoader) {
      tableLoader.remove(); // Hide spinner once rendered
    }
  });
}

// Some profile types let users choose what a manifest is for (e.g. a batch of
// samples) in a '#manifest_group' dropdown menu
// The choice is sent as the request parameter named by its 'data-param'.
function getManifestGroupData() {
  const $group = $('#manifest_group');
  const param = $group.data('param');
  if (!$group.length || !param) {
    return {};
  }
  return { [param]: $group.val() || '' };
}

function withManifestGroup(url) {
  const query = $.param(getManifestGroupData());
  if (!url || !query) {
    return url;
  }
  return url + (url.includes('?') ? '&' : '?') + query;
}

// Ask the server to run a check given by `task` for `component` before
// an action goes ahead. If the check passes, `onSuccess` is called to
// carry out the action. Otherwise, a warning or error message is
// displayed in a dialog entitled `title` or `fallbackMessage` if the
// check returns no message or the request failed. 
// `extraData` is sent along with the check e.g. the batch of samples 
// that a manifest is for.
function proceedIfCheckPasses(task, component, title, fallbackMessage, onSuccess, extraData = {}) {
  $.ajax({
    url: copoFormsURL,
    type: 'POST',
    headers: { 'X-CSRFToken': $.cookie('csrftoken') },
    data: {
      ...extraData,
      task: task,
      component: component,
      profile_id: $('#profile_id').val(),
      schema_name: $('#schema_name').val(),
    },
  })
    .done(function (data) {
      let feedback = (data && data.action_feedback) || {};
      if (feedback.status === 'success') {
        onSuccess();
        return;
      }
      BootstrapDialog.show({
        title: title,
        message: feedback.message || fallbackMessage,
        type:
          feedback.status === 'warning'
            ? BootstrapDialog.TYPE_WARNING
            : BootstrapDialog.TYPE_DANGER,
      });
    })
    .fail(function () {
      BootstrapDialog.show({
        title: 'Error',
        message: fallbackMessage + ' Please try again.',
        type: BootstrapDialog.TYPE_DANGER,
      });
    });
}