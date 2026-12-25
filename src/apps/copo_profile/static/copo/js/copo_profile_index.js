// Global variables 
let componentName;
let csrfToken;
let $gridCount;
let $gridTotal;
let tableId;
let groups;
let profileActions = {};

function getProfileType() {
  return $('#profileType').find(':selected').val();
}

function getGroups() {
  // Parse the stringified list into an array
  const value = $('#groups').val();

  // Return value if it is already an array
  if (Array.isArray(value)) return value;

  // Parse string list
  return value
    .slice(1, -1)
    .split(',')
    .map((s) => s.trim().replace(/^'|'$/g, ''));
}

function getProfilesVisibleLength() {
  return Number($('#profilesVisibleLength').val());
}

function getProfilesTotal() {
  return Number($('#profilesTotal').val());
}

function getProfilesPerPage() {
  return Number($('#profilesPerPage').val());
}

function registerProfileAction(action, handler) {
  // Options:
  // - run(profileId, $button): called when the button is clicked
  // - isAvailable({ $panel, canEditDelete }) (optional): false hides the button
  // - getLabel($panel) (optional): the button's label for the profile
  profileActions[action] = handler;
}

registerProfileAction('release_study', {
  run: function (profileId, $button) {
    const $studyStatusEl = $(`#studyStatus_${profileId}`);

    if ($studyStatusEl.length == 0) {
      alert('Unable to process request.');
      return;
    }

    if ($studyStatusEl.text() == 'PUBLIC') {
      alert('Study is already published.');
      return;
    }

    const result = confirm(
      'Are you sure that you would like to publish the study?'
    );

    if (result) {
      const url = `/copo/copo_profile/${profileId}/release_study`;
      $.ajax({
        url: url,
      })
        .done(function (data) {
          $studyStatusEl.html('PUBLIC');
          $(`#studyReleaseDate_${profileId}`).html(data['study_release_date']);

          // Hide the 'Publish study' button after the study has been published
          $button.hide();
        })
        .fail(function (data) {
          alert(data.responseText);
        });
    }
  },
});

// e.g. 348, 1.25K, 12.9K, 129K, 1.29M at most 5 characters
const compactCount = new Intl.NumberFormat('en-GB', {
  notation: 'compact',
  maximumSignificantDigits: 3,
});

$(document).on('document_ready', function () {
  //****************************** Event handlers block *************************//
  componentName = $('#nav_component_name').val();
  csrfToken = $.cookie('csrftoken');
  const copoProfileIndexURL = '/copo/';
  const copoAcceptRejectURL = '/copo/dtol_submission/accept_reject_sample';
  const copoVisualsURL = '/copo/copo_visualize/';
  const componentMeta = get_component_meta(componentName);
  tableId = componentMeta.tableID;
  const tableLoader = $('<div class="copo-i-loader"></div>');

  const profilesTotal = getProfilesTotal();
  const profilesVisibleLength = getProfilesVisibleLength();
  groups = getGroups();

  $(document).data('page', 1);
  $(document).data('blockRequest', false);
  $(document).data('endPagination', false);
  $(document).data('profilesTotal', profilesTotal);

  $gridCount = $('#grid-count');
  $gridTotal = $('#grid-total');

  // Create an object to store the arguments to
  // be passed to the function
  let obj = {
    tableLoader: tableLoader,
    copoProfileIndexURL: copoProfileIndexURL,
    page: $(document).data('page'),
    copoVisualsURL: copoVisualsURL,
    component: componentName,
    onScroll: false,
  };

  // Trigger refresh of the table div to reflect the changes made
  $('#copo-sidebar-info #page_alert_panel').on(
    'refreshtable2 reloadWebPage2',
    async function (event) {
      event.stopPropagation();
      if (event.type === 'refreshtable2') {
        obj.page = 1;
        obj.onScroll = false;

        // Reset the page number to 1
        $(document).data('page', obj.page);

        // Load new content or updated content
        loadProfileRecords(obj);

        // Reload web page if no profiles exist
        reloadIfNoProfiles();

        // Reload the scroll handler after table refresh
        setProfileDivScroll(obj, tableLoader);

        if ($(document).data('profilesTotal') != Number($gridCount.text())) {
          $(document).data('endPagination', false);
          $(document).data('blockRequest', false);
        }
      } else if (event.type === 'reloadWebPage2') {
        // Trigger reload of the web page based on the value of 'grid-total'
        // i.e. when one profile record is created
        // to have the change reflected on the web page
        if ($gridCount.text() === '' && $gridTotal.text() === '') {
          // Queue 'creation' tour stage then, reload the page
          await queueTourStage(componentName, 'creation', () => {
            setTimeout(() => window.location.reload(), 1000);
          });
        }
      }
    }
  );

  // Trigger reload of the web page when no profile
  // records exist to have the change reflected on
  // the web page
  $gridTotal.on('reloadWebPage1', async function () {
    // reloadIfNoProfiles(tableId);
    // Queue 'overview' tour stage then, reload the page
    await queueTourStage(componentName, 'overview', () => {
      reloadIfNoProfiles();
    });
  });

  // Store the title displayed when a user hovers the ellipsis/profile options icon
  $(document).data('profileOptionsTitle', $('.row-ellipsis').attr('title'));

  // Add new profile button
  $(document).on('click', '.new-component-template', function () {
    var argsDict = { profile_type: getProfileType() };
    initiate_form_call(componentName, argsDict);
  });

  $(document).on('click', '#accept_reject_shortcut', function () {
    document.location = copoAcceptRejectURL;
  });

  // Display 'Accept/reject' button for sample managers
  if (groups.some((g) => g.includes('sample_managers'))) {
    const pageIcons = $('.copo-page-icons');
    if (!pageIcons.is(':visible')) pageIcons.show();
    $('#accept_reject_shortcut').css('display', 'inline-flex');
  }

  // Display empty profile message for potential first time users
  set_empty_component_message(profilesTotal);

  // No profile records exist
  if (profilesVisibleLength === 0) {
    $('#bottomPanel').hide();
    $('.component-legend[data-template!="true"]').hide();
    $('.other-projects-accessions-filter-checkboxes').hide();
    return false;
  }

  initialiseProfileActionsPopover();

  if ($('#sortProfilesBtn').length) {
    // Set first option of sort menu
    $('#sortProfilesBtn')[0].selectedIndex = 0;
  }

  $gridCount.text(profilesVisibleLength); // Number of profile records visible

  //  Total number of profile records for the user
  $gridTotal.text(profilesTotal);

  let divGrid = $('div.grid');

  appendRecordComponents(divGrid);
  initialiseComponentDropdownMenu(); // Initialise the component dropdown menu
  filterActionMenu();
  updateCounts(copoVisualsURL);

  setProfileGridHeading(divGrid); // Set profile grid heading

  profileInfoPopover(divGrid); // Initialise 'view more' information popover for profile records

  $('#sortProfilesBtn').on('change', function () {
    const optionSelected = this.value;
    sortProfileRecords(optionSelected);
  });

  $('#releasestudy').each(function (e) {
    const profileStatus = $(e)
      .closest('.copo-records-panel')
      .attr('study-status');

    alert(profileStatus);

    if (profileStatus == undefined) {
      $(e)
        .attr('aria-disabled', true)
        .attr('role', 'link')
        .css('pointer-events', 'none')
        .css('color', 'grey');
    }
  });

  $(document).data('sortByDescendingOrder', true);

  $(document).on('click', '.ui.menu > div', function (e) {
    const el = $(e.currentTarget);
    el.closest('.grid').removeClass('grid-selected');
    el.closest('.panel.panel-profile .panel-heading')
      .next('.grid-panel-body')
      .removeClass('grid-panel-body-selected');
  });

  // Profile action buttons are handled by whoever registered
  // their action (see registerProfileAction)
  $(document).on('click', 'button.action', function (e) {
    const $el = $(e.currentTarget);
    const handler = profileActions[$el.data('action-type')];
    if (handler) {
      handler.run($el.data('profile-id'), $el);
    }
  });

  // Toggle the visibility of the button to
  // sort in ascending order or descending order
  $(document).on('click', '#sortIconId', function (e) {
    let option = $('#sortProfilesBtn').val();

    $(this).toggleClass('sort-down fa fa-sort-down');
    $(this).toggleClass('sort-up fa fa-sort-up');

    if ($('i.sort-down').length) {
      $(document).data('sortByDescendingOrder', true);
      sortProfileRecords(option);
    } else {
      $(document).data('sortByDescendingOrder', false);
      sortProfileRecords(option);
    }

    e.preventDefault();
  });

  // Hide the profile options popover, display 'View profile options'
  // on hover of the profile options ellipsis icon and unhighlight
  // focus on desired profile grid
  $(document).on('click', `#${tableId}`, function () {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
    $('.row-ellipsis').attr('title', $(document).data('profileOptionsTitle'));
  });

  $(document).on('click', '.copo-main', function () {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
    $('.row-ellipsis').attr('title', $(document).data('profileOptionsTitle'));
  });

  $(document).on('click', '.copo-sidebar', function () {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
    $('.row-ellipsis').attr('title', $(document).data('profileOptionsTitle'));
  });

  $(document).on('click', '#editProfileBtn', function (e) {
    const profileId = $(this).data('profile-id');
    const profileType = $(this).data('profile-type');
    editProfileRecord(profileId, profileType);
  });

  $(document).on('click', '#deleteProfileBtn', function (e) {
    const profileId = $(this).data('profile-id');
    deleteProfileRecord(profileId);
  });

  $(document).on('click', '#profileOptionsPopoverCloseBtn', function () {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
  });

  $(document).on('click', '#showMoreProfileInfoCloseBtn', function () {
    $('#showMoreProfileInfoBtn[rel="popover"]').popover('hide');
  });

  // Initial call to trigger infinite scroll once user scrolls downwards
  // to display more profile records that exist
  setProfileDivScroll(obj, tableLoader);

  // Show a button which once a user hovers, it'll indicate that the
  // user can scroll downwards to view more profile records that were created
  let navigateToBottomOfPageBtn = $('#navigateToBottom');

  $gridCount.text() < $gridTotal.text() && $(window).scrollTop() < 100
    ? navigateToBottomOfPageBtn.addClass('show')
    : navigateToBottomOfPageBtn.removeClass('show');

  // Navigate to the top of the web page on button clicked
  let navigateToTopOfPageBtn = $('#navigateToTop');

  $(window).on('scroll', function () {
    if ($(window).scrollTop() > 100) {
      // Hide the 'scroll down' button
      if (navigateToBottomOfPageBtn.hasClass('show'))
        navigateToBottomOfPageBtn.removeClass('show');
      // Show 'scroll up' button
      navigateToTopOfPageBtn.addClass('show');
    } else {
      navigateToTopOfPageBtn.removeClass('show');
    }
  });

  navigateToTopOfPageBtn.on('click', function (e) {
    e.preventDefault();
    $('html, body').animate(
      {
        scrollTop: 0,
      },
      '300'
    );
  });

  // On web page reload/refresh, sort profile records
  // by default sort option and method
  window.onload = () => {
    if ($('#sortProfilesBtn').length) {
      let option = $('#sortProfilesBtn').val();
      sortProfileRecords(option);
    }
  };

  // Programmatically, scroll down the web page a little if a user decides to
  // click the button which indicates on hover to scroll down to view more profiles
  navigateToBottomOfPageBtn.click(function () {
    $('html, body').animate(
      {
        scrollTop: document.body.scrollHeight + 30,
      },
      'slow'
    );
    navigateToBottomOfPageBtn.removeClass('show'); // Hide 'scroll down' button
  });
}); // End document ready

//****************************** Functions block ******************************//

function initialiseProfileActionsPopover() {
  $('.grid').each(function () {
    const $grid = $(this);
    const $panel = $grid.find('.copo-records-panel');
    const profileType = $panel.data('profile-type')?.toLowerCase().trim();
    const isShared = $panel.data('is-shared-profile');

    const actionButtons =
      profileType && profile_type_def
        ? profile_type_def[profileType]?.actionButtons || []
        : [];

    // Display edit and delete buttons for shared profiles if the user is a data manager,
    // otherwise, only show them for non-shared profiles
    const canEditDelete =
      !isShared || (isShared && groups.some((g) => g === 'data_managers'));

    const hasActions = canEditDelete || actionButtons.length > 0;

    // Remove the ellipsis div if no actions exist
    if (!hasActions) {
      $grid.find('.row-ellipsis').remove();
      return;
    }

    // Otherwise, initialise the popover, 'View profile options', for each profile record
    const $ellipsis = $grid.find('.profile-ellipsis[data-toggle="popover"]');

    $ellipsis
      .popover({ sanitize: false, container: 'body' })
      .click(function (e) {
        $(this).popover('toggle');
        $('.profile-ellipsis[data-toggle="popover"]').not(this).popover('hide');
        e.stopPropagation();
      })
      .on('inserted.bs.popover', function () {
        const $trigger = $(this);
        const $popover = $trigger.data('bs.popover').tip();

        // Move popover to body
        $('body').append($popover);

        // Position popover
        const offset = $trigger.offset();
        $popover.css({
          top: offset.top,
          left: offset.left + $trigger.outerWidth() + 10,
          position: 'absolute',
          zIndex: 1050,
        });
      })
      .on('show.bs.popover', function () {
        // Hide 'View profile options' title from the popover on hover
        $('.row-ellipsis').attr('title', '');

        const $content = $('<div></div>');
        const profileId = $grid.find('.row-title span').attr('id');
        const profileType = $panel.data('profile-type');

        const $editButton = $(
          `<button id="editProfileBtn" class="popover-action-btn popover-action-btn-blue" title="Edit record"
              data-profile-id="${profileId}"
              data-profile-type="${profileType}">
              <i class="fa fa-pencil"></i>Edit</button>`
        );

        const $deleteButton = $(
          `<button id="deleteProfileBtn" class="popover-action-btn popover-action-btn-red" title="Delete record"
              data-profile-id="${profileId}">
              <i class="fa fa-trash-can"></i>Delete</button>`
        );

        if (canEditDelete) {
          $content.append($editButton, $deleteButton);
        }

        // Add action buttons for both shared and non-shared profiles.
        // The handler registered for a button's action can hide it
        // or change its label for the profile (see registerProfileAction).
        actionButtons.forEach((item) => {
          const action = record_action_button_def[item];
          if (!action) {
            console.warn(`Unknown ${componentName} action button: ${item}`);
            return;
          }
          const handler = profileActions[action.action] || {};
          if (
            handler.isAvailable &&
            !handler.isAvailable({ $panel, canEditDelete })
          ) {
            return;
          }
          const label = handler.getLabel
            ? handler.getLabel($panel)
            : action.label;
          const title = handler.getLabel ? label : action.title;
          const $button = $(
            `<button id="${item}" class="popover-action-btn popover-action-btn-teal action" title="${title}"
            data-action-type="${action.action}" data-profile-id="${profileId}">
            <i class="${action.icon_class}"></i>${label}
          </button>`
          );
          $content.append($button);
        });

        // Apply content to the popover
        $(this).attr('data-content', $content.html());
      });
  });
}

function enableExpandableMenuOnHover() {
  $(document)
    .off('mouseenter.menuExpand mouseleave.menuExpand')
    .on('mouseenter.menuExpand', '.menu.comp.many-items', function () {
      const $menu = $(this);

      // Adjust grid to show expanded menu
      $menu.closest('.grid').css({
        overflow: 'visible',
        zIndex: 9999,
      });

      $menu.addClass('menu-expanded');
    })
    .on('mouseleave.menuExpand', '.menu.comp.many-items', function () {
      const $menu = $(this);

      $menu.removeClass('menu-expanded');

      // Restore grid
      $menu.closest('.grid').css({
        overflow: '',
        zIndex: '',
      });
    });
}

function loadProfileRecords(obj) {
  // Save current scroll position before refreshing the table
  const scrollPosition = $(window).scrollTop();

  // Destructure properties from obj
  let {
    tableLoader,
    copoProfileIndexURL,
    page,
    copoVisualsURL,
    componentName,
    onScroll,
  } = obj;

  $.ajax({
    type: 'GET',
    url: copoProfileIndexURL,
    data: {
      page: page,
    },
    success: function (data) {
      if (data.end_pagination) {
        if ($(document).data('profilesTotal') === Number($gridCount.text())) {
          // Stop further fetching of profile records
          $(document).data('endPagination', true);
          $(document).data('blockRequest', true);
        } else {
          // Continue fetching profile records
          $(document).data('endPagination', false);
          $(document).data('blockRequest', false);
        }
      } else {
        $(document).data('blockRequest', false);
      }

      // Empty the table if not scrolling
      if (!onScroll) {
        $(`#${tableId}`).empty();
      }

      let content = $(data.content);

      // Appends the html template from the 'copo_profile_record.html' to the 'copo_profiles_table' div
      // Check if the content already exists in the div, if it does, replace it with the new content
      let existingRecords = $(`#${tableId}`).find('.grid');

      // Iterate through incoming records
      content.each(function () {
        let incomingRecordId = $(this).find('.row-title span').attr('id');

        let existingRecord = existingRecords
          .find(`#${incomingRecordId}`)
          .closest('.grid');

        if (existingRecord.length) {
          // Replace the existing record with the incoming record
          existingRecord.replaceWith($(this));
        } else {
          // Append the new record if it doesn't exist
          // only if the welcome message is not visible
          // since the web page will reload when the
          // first record is created
          let welcomeMessage = $('.page-welcome-message');

          if (!welcomeMessage.is(':visible')) {
            $(`#${tableId}`).append($(this));
          }
        }
      });

      let divGrid = $('div.grid');
      appendRecordComponents(divGrid); // Adds 'Components' buttons

      // Initialise functions for the profile grids beyond the 8 records that are shown by default
      refresh_tool_tips(); // Refreshes/reloads/reinitialises all popover and dropdown functions
      initialiseRecords(copoVisualsURL);

      setProfileGridHeading(divGrid); // Set profile grid heading
      profileInfoPopover(divGrid); // Initialise 'view more' information popover for profile records

      $gridCount.text(divGrid.length); // Increment the number of profile records displayed

      // Set the total number of profile records
      $gridTotal.text(data.profiles_total);
      $(document).data('profilesTotal', data.profiles_total);

      // Remove duplicate profile records by ID
      removeInvalidAndDuplicateProfiles();

      tableLoader.remove(); // Remove loading spinner

      // Restore scroll position after the content is loaded
      $(window).scrollTop(scrollPosition);
    },
    error: function () {
      alert(`Couldn't retrieve ${componentName}s!`);
    },
  });
}

function appendRecordComponents(grids) {
  // Loop through each grid
  grids.each(function () {
    const $grid = $(this).closest('.grid');
    let recordId = $grid.find('.row-title span').attr('id');
    let profileType = $grid.find('.copo-records-panel').data('profile-type');
    const components = get_profile_components(profileType);

    // Ensure the profile type is valid and has components
    if (components?.length) {
      profileType = profileType.toLowerCase().trim();
    } else {
      console.warn(
        `'${profileType}' profile type is undefined or has no components`
      );
      return; // No components so skip
    }

    // Add component buttons to the menu for each profile record
    let $menuParentElement = $grid.find('#expandingMenu');
    let $menuComp = $menuParentElement.find('.comp');
    let $componentButtons = createComponentButtons(recordId, profileType);

    $($menuParentElement).attr('id', 'menu_' + recordId);
    $menuComp.append($componentButtons);
  });
}

function editProfileRecord(profileRecordId, profileType) {
  // Hide the popover
  $('.profile-ellipsis[data-toggle="popover"]').popover('hide');

  $.ajax({
    url: copoFormsURL,
    type: 'POST',
    headers: { 'X-CSRFToken': csrfToken },
    data: {
      task: 'form',
      component: componentName,
      target_id: profileRecordId,
      profile_type: profileType,
    },
    success: function (data) {
      json2HtmlForm(data);
    },
    error: function () {
      alert(`Couldn't build ${componentName} form!`);
    },
  });
}

function deleteProfileRecord(profileRecordId) {
  const copoDeleteProfile = '/copo/copo_profile/delete';

  // Hide the popover
  $('.profile-ellipsis[data-toggle="popover"]').popover('hide');

  // Show a modal dialog to confirm if a user would like to delete the profile
  BootstrapDialog.show({
    title: 'Delete Profile',
    message:
      '<b>Are you sure that you would like this profile to be deleted?</b>' +
      '</br></br>You<strong> would not</strong> be able to retrieve the profile after it has been deleted.',
    cssClass: 'copo-modal1',
    closable: false,
    animate: true,
    type: BootstrapDialog.TYPE_WARNING,
    buttons: [
      {
        label: 'Cancel',
        cssClass: 'tiny ui basic button',
        action: function (dialogRef) {
          dialogRef.close();
        },
      },
      {
        label: 'Confirm',
        cssClass: 'tiny ui basic button dialog_confirm',
        action: function (dialogRef) {
          $.ajax({
            url: copoDeleteProfile,
            type: 'POST',
            headers: { 'X-CSRFToken': csrfToken },
            data: {
              task: 'validate_and_delete',
              component: componentName,
              target_id: profileRecordId,
            },
          })
            .done(function (data) {
              // Show a feedback message to the user.
              // A warning is displayed when a profile is deleted but its
              // clean-up process did not complete successfully.
              // This can occur in cases like when a Sapio project under an EDP profile
              // could not be removed successfully.
              const actionFeedback =
                data && data.action_feedback && data.action_feedback.status
                  ? data.action_feedback
                  : { message: 'Profile deleted!', status: 'success' };

              do_crud_action_feedback(actionFeedback);

              // Remove the deleted profile record from the web page
              document
                .getElementById(profileRecordId)
                .closest('.grid')
                .remove();

              // Close any other dialog that might be opened still
              $.each(BootstrapDialog.dialogs, function (id, dialog) {
                dialog.close();
              });

              // Add an event listener that will reload a particular div to
              // reflect the changes made after a record has been deleted
              // This ensures that the 'gridCount' is updated
              var event = jQuery.Event('refreshtable2');
              $('#copo-sidebar-info #page_alert_panel').trigger(event);

              // Decrement the total number of profile records displayed
              $gridTotal.text(profilesTotal - 1);

              // Update the profile type legend after
              // a profile record has been deleted
              updateLegend();

              // Refresh the web page when no profile records exist
              if ($gridTotal.text() === '0') {
                // Hide divs
                $('#sortProfilesDiv').hide();
                $('#bottomPanel').hide();
                $('.component-legend[data-template!="true"]').hide();
                $('.other-projects-accessions-filter-checkboxes').hide();

                var event = jQuery.Event('reloadWebPage1');
                $gridTotal.trigger(event);
              }
            })
            .fail(function (data_response) {
              const email = $('#copo_email').val();
              const message =
                'This profile cannot be deleted because it still has data associated with it ' +
                'such as samples, data files, submissions or other records.';
              let $content = '<div>';

              $content +=
                '<div style="margin-bottom: 10px; padding-bottom: 15px; font-weight: bold">' +
                message +
                '</div>';
              $content += '<p style="margin-top:10px">Please contact ';
              $content +=
                '<a style="text-decoration: underline;" href="mailto:' +
                email +
                '">' +
                email +
                '</a> ';
              $content += 'if you would like this profile to be deleted.</p>';
              $content += '</div>';

              BootstrapDialog.show({
                title: 'Profile cannot be deleted',
                message: $content,
                cssClass: 'copo-modal1',
                closable: true,
                animate: true,
                type: BootstrapDialog.TYPE_DANGER,
              });
            });
        },
      },
    ],
  });
}

function removeInvalidAndDuplicateProfiles() {
  const $container = $(`#${tableId}`);
  if (!$container.length) return;

  const seen = new Set();
  $container.find('.grid').each(function () {
    const $grid = $(this);
    const recordId = $grid.find('.row-title span').attr('id');

    // Remove duplicate .grid DOM nodes that represent the same record id
    if (!recordId || seen.has(recordId)) {
      $gridTotal.text(Number($gridTotal.text()) - 1);
      $grid.remove();
      return;
    }

    seen.add(recordId);

    //  Remove .grid DOM nodes that do not have profile types
    const profileType = $grid.find('.copo-records-panel').data('profile-type');
    if (!profileType) {
      console.warn('Grid missing profileType — skipped', recordId);
      return;
    }
    // Display warning if a profile has no components
    const components = get_profile_components(profileType.toLowerCase().trim());
    if (!components || !components.length) {
      console.warn(
        `${profileType} profile with ID, ${recordId} profile has no components`
      );
      return;
    }
  });

  // Update counters
  const visibleCount = $container.find('.grid:visible').length;
  const totalInDom = $container.find('.grid').length;

  $gridCount.text(visibleCount);
  $gridTotal.text(totalInDom);
  $(document).data('profilesTotal', totalInDom);
}

function sortProfileRecords(option) {
  // Determine the query selector
  let selector = (element) =>
    new Date(
      element.querySelector('.date-created-div').getAttribute('date-created')
    ).getTime(); // 'date-created' selector
  let isValueNumeric = false;

  switch (option) {
    case 'date-created':
      selector = (element) =>
        new Date(
          element
            .querySelector('.date-created-div')
            .getAttribute('date-created')
        ).getTime();
      isValueNumeric = true;
      break;
    case 'title':
      // Remove parentheses if present from title
      selector = (element) =>
        element
          .querySelector('.row-title span')
          .innerText.replace(/\s*\(.*?\)\s*/g, '');
      break;
    case 'type':
      selector = (element) =>
        element
          .querySelector('.copo-records-panel')
          .getAttribute('data-profile-type');
      break;
    default:
      isValueNumeric = true;
      selector = (element) =>
        new Date(
          element
            .querySelector('.date-created-div')
            .getAttribute('date-created')
        ).getTime(); // 'date-created' selector
  }

  // Choose the order method
  const descendingOrder = $(document).data('sortByDescendingOrder');
  const isNumeric = isValueNumeric;

  // Select all (profile grid) elements
  const elements = [...document.querySelectorAll('.grid')];

  // Find parent node
  const parentElement = elements[0].parentNode;

  // Sort the elements
  const collator = new Intl.Collator(undefined, {
    numeric: isNumeric,
    sensitivity: 'base',
  });

  elements
    .sort((elementA, elementB) => {
      const [firstElement, secondElement] = descendingOrder
        ? [elementB, elementA]
        : [elementA, elementB];
      const textOfFirstElement = selector(firstElement);
      const textOfSecondElement = selector(secondElement);
      return collator.compare(textOfFirstElement, textOfSecondElement);
    })
    .forEach((element) => parentElement.appendChild(element));
}

function doRenderProfileCounts(data) {
  const stats = data.profiles_counts;

  if (stats) {
    stats.forEach(({ profile_id, counts }) => {
      Object.entries(counts || {}).forEach(([component, count]) => {
        const $count = $(`#${profile_id}_${component}`);
        $count
          .text(compactCount.format(count))
          .attr(
            'title',
            `${$count.data('title')}: ${count.toLocaleString('en-GB')}`
          );
      });
    });
  }
}

function getTitleByValue(value) {
  // Function to get the title from the profile type
  // dropdown menu based on a given value
  return $("#profileType option[value='" + value + "']").attr('title');
}

function displayLegend(legendData) {
  let $legend = $('.component-legend[data-legend="profile_types"]');
  const $group = $legend.find('.component-legend-group');

  // Sort alphabetically by acronym then build legend items
  legendData.sort((a, b) =>
    a.profileTypeAcronym.localeCompare(b.profileTypeAcronym)
  );

  legendData.forEach((element) => {
    // Avoid duplicate legend data
    const existingLabels = $group
      .find('.component-legend-group-item')
      .map(function () {
        return $(this).text().trim().toLowerCase();
      })
      .get();

    const labelKey = element.profileTypeAcronym.trim().toLowerCase();
    if (existingLabels.includes(labelKey)) return;

    // Create the legend item with profile-type colour accent
    const c = element.profileTypeColour;
    const $item = $(`
      <li class="component-legend-group-item" style="border-left: 3px solid ${c}; background: ${c}18;">
        <i class="fa fa-info-circle component-legend-info-icon"></i>
        <span class="component-legend-text">${element.profileTypeAcronym}</span>
        <span class="fa fa-circle component-legend-circle" style="color:${c};"></span>
      </li>
    `);

    $group.append($item);

    // Add popover with expanded name and description (must be in DOM first)
    const popoverContent =
      element.profileTypeDescription || element.profileType;
    $item.find('.component-legend-info-icon').webuiPopover({
      title: element.profileType,
      content: `<div class="webpop-content-div">${popoverContent}</div>`,
      trigger: 'hover',
      width: 280,
      arrow: true,
      placement: 'auto',
      dismissible: true,
      delay: { show: 200, hide: 100 },
    });
  });
}

function updateCounts(copoVisualsURL) {
  $.ajax({
    url: copoVisualsURL,
    type: 'POST',
    headers: {
      'X-CSRFToken': csrfToken,
    },
    data: {
      task: 'profiles_counts',
      component: componentName,
    },
    success: function (data) {
      doRenderProfileCounts(data);
    },
    error: function () {
      alert(`Couldn't retrieve ${componentName}s information!`);
    },
  });
}

function createComponentButtons(recordId, profileType) {
  const components = get_profile_components(profileType);
  if (components.length === 0) return; // No components so skip

  // Group components by 'group' field value
  const grouped = groupComponentsByGroupName(components);

  const componentsDIV = $('<div/>', {
    class: 'item',
  });

  Object.entries(grouped).forEach(([groupName, groupItems]) => {
    if (groupItems.length === 0) return;
    // Components with subcomponents i.e. dropdown menus
    // Render as dropdown if group is non-empty and has more than one subcomponent
    const isDropdownMenu = groupName && groupItems.length > 1;

    if (isDropdownMenu && groupName) {
      const dropdown = createDropdownWrapper(
        groupName,
        groupItems,
        recordId,
        false
      );
      componentsDIV.append(dropdown);
    } else {
      // Single/Standalone component
      // These are components that do not have
      // subcomponents or a dropdown menu and are not parent components.
      groupItems.forEach((item) => {
        const anchor = createComponentAnchor(item, recordId, false);
        componentsDIV.append(anchor);
      });
    }
  });

  return componentsDIV;
}

function filterActionMenu() {
  $('.copo-records-panel').each(function (idx, el) {
    let t = $(el).data('profile-type');
    let s = $(el).attr('study-status');
    studyStatus = '';

    if (s != undefined) {
      studyStatus = s.toUpperCase();
    }

    $(el).find('a[profile_component]').hide();
    $(el)
      .find('a[profile_component=' + t + ']')
      .show();

    if (s == undefined || s != 'PRIVATE') {
      $(el).find("a[data-actionType ='release_study']").hide();
    }
  });
}

function setProfileGridHeading(grids) {
  let profilesLegendList = [];
  let existingRecords = $(`#${tableId}`).find('.grid');

  grids.each(function () {
    $(this)
      .find('.copo-records-panel')
      .each(function (idx, el) {
        const $panel = $(el);
        const isShared = $panel.data('is-shared-profile');

        const profileType = $panel.data('profile-type');
        if (!profileType) return; // No profile type so skip

        // Shared profiles don't have a registered profile type definition,
        // so skip the components check for them
        if (!isShared) {
          const components = get_profile_components(profileType);
          if (!components?.length) return; // No components so skip
        }

        let recordId = $panel.find('.row-title span').attr('id');
        let existingRecord = existingRecords
          .find(`#${recordId}`)
          .closest('.grid');

        let colour;
        let acronym;
        let legendData;

        if (isShared) {
          acronym = 'Shared With Me';
          colour = '#9e9e9e';

          legendData = {
            profileType: acronym,
            profileTypeAcronym: 'SHARED',
            profileTypeColour: colour,
            profileTypeDescription:
              'Profiles that other users have shared with you.',
          };
        } else {
          acronym = profileType.toUpperCase();
          const ptDef = profile_type_def[profileType.toLowerCase()];
          colour = ptDef['widget_colour'];

          legendData = {
            profileType:
              getTitleByValue(profileType) || toTitleCase(profileType),
            profileTypeAcronym: acronym.toUpperCase(),
            profileTypeColour: colour,
            profileTypeDescription: ptDef.description || '',
          };
        }

        // If the record exists then, update the heading and colour else, set it
        const $targetElement = existingRecord.length ? existingRecord : $(el);
        const $heading = $targetElement.find(
          '.panel.panel-profile .panel-heading'
        );
        const $titleSpan = $heading.find('.row-title span');

        // Set the accent colour as a CSS custom property so dark-mode CSS
        // can override the tinted background without fighting inline styles.
        $heading[0].style.setProperty('--profile-accent', colour);
        $titleSpan.find('small').remove(); // Replace acronym
        $titleSpan.append(`<small> (${acronym.toUpperCase()}) </small>`);

        // Convert the string to a list separated by commas
        let currentProfileLegendData = $('.component-legend-group-item')
          .text()
          .replace(/\s+/g, ',')
          .split(',');

        if (
          !profilesLegendList
            .map((x) => x.profileType)
            .includes(legendData.profileType) &&
          !currentProfileLegendData.includes(legendData.profileTypeAcronym)
        ) {
          profilesLegendList.push(legendData);
        }
      });
  });

  displayLegend(profilesLegendList);
}

function initialiseRecords(copoVisualsURL) {
  filterActionMenu();
  updateCounts(copoVisualsURL);

  $('.ui.menu > div').click(function (e) {
    const el = $(e.currentTarget);
    el.closest('.grid').removeClass('grid-selected');
    el.closest('.panel.panel-profile .panel-heading')
      .next('.grid-panel-body')
      .removeClass('grid-panel-body-selected');
  });

  $('#profileOptionsPopoverCloseBtn').click(function () {
    $('.profile-ellipsis[data-toggle="popover"]').popover('hide');
  });

  $('#showMoreProfileInfoCloseBtn').click(function () {
    $('#showMoreProfileInfoBtn[rel="popover"]').popover('hide');
  });

  // Initialise the component dropdown menu
  initialiseComponentDropdownMenu();

  // Initialise the popover 'View profile options' for each profile record
  initialiseProfileActionsPopover();

  // Enable hover for menus with 'many-items' class
  enableExpandableMenuOnHover();
}

function profileInfoPopover(grids) {
  grids.each(function () {
    let showMoreProfileInfoBtn = $(this)
      .closest('.grid')
      .find('#showMoreProfileInfoBtn[rel="popover"]');

    showMoreProfileInfoBtn
      .popover({
        html: true,
        trigger: 'click',
        sanitize: false,
        container: 'body',
        // Custom class lets the CSS cap this popover's height and add a scrollbar
        // without affecting the narrow Edit/Delete options popover.
        template:
          '<div class="popover profile-details-popover" role="tooltip"><div class="arrow"></div><h3 class="popover-title"></h3><div class="popover-content"></div></div>',
        title: function () {
          let $showMoreProfileInfoCloseBtn =
            '<i id="showMoreProfileInfoCloseBtn" class="fa fa-times pull-right"></i>';
          return $showMoreProfileInfoCloseBtn;
        },
        content: function (e) {
          return $(this)
            .closest('.grid-panel-body')
            .find('#showMoreProfileInfoContent')
            .children('.popover-content')
            .html();
        },
      })
      .click(function (e) {
        e.preventDefault(); // Prevents one from being automatically redirected to the top of the page
        $(this).popover('toggle');
        $('#showMoreProfileInfoBtn[rel="popover"]').not(this).popover('hide');
        e.stopPropagation();

        // Initialise tooltips for relevant info icons if popover is visible
        const tooltipClasses = [
          'shared-owner-info-icon',
          'associated_type_info_icon',
          'sequencing-centre-info-icon',
        ];

        if ($(this).popover().is(':visible')) {
          tooltipClasses.forEach((cls) => {
            if ($(this).popover().find(`.${cls}`).length) {
              $(`.${cls}`).tooltip();
            }
          });
        }
      });
  });
}

function reloadIfNoProfiles() {
  if ($gridTotal.text() === '0' || $(`#${tableId}`).children().length === 0) {
    setTimeout(function () {
      window.location.reload();
    }, 1000);
  }
}

function setProfileDivScroll(obj, tableLoader) {
  $(window)
    .off('scroll')
    .on('scroll', function () {
      const margin = $(document).height() - $(window).height() - 200;
      const profilesTotal = $(document).data('profilesTotal');

      let blockRequest = $(document).data('blockRequest');
      let endPagination = $(document).data('endPagination');
      let page = $(document).data('page');
      let gridCount = Number($gridCount.text());

      // Calculate max number of pages
      const profilesPerPage = getProfilesPerPage();
      const maxPages = Math.ceil(profilesTotal / profilesPerPage);

      // Trigger infinite scroll once user scrolls downwards to
      // display more profile records that exist
      if (profilesTotal > gridCount) {
        blockRequest = false;
      }

      if (profilesTotal === gridCount) {
        endPagination = true;
      } else {
        endPagination = false;
      }

      // Update the values of the variables
      $(document).data('blockRequest', blockRequest);
      $(document).data('endPagination', endPagination);

      if ($(window).scrollTop() > margin && !blockRequest && !endPagination) {
        // Increment the page and load new or updated content
        if (page < maxPages) {
          page += 1; // Increment the page if more pages are available
          $(document).data('page', page);
          $('#component_table_loader').append(tableLoader); // Show loading spinner

          obj.page = page;
          obj.onScroll = true;
          loadProfileRecords(obj);
        } else {
          // Prevent further scrolling when all pages are loaded
          $(document).data('endPagination', true);
          $(document).data('blockRequest', true);
        }
      }
    });
}

function fetchVisibleProfileTypes() {
  let profileTypesLst = [];

  $('.copo-records-panel').each(function () {
    // Get non-empty profile type value
    const profileType = $(this).data('profile-type');

    if (profileType && !profileTypesLst.includes(profileType)) {
      profileTypesLst.push(profileType);
    }
  });

  // Convert all elements to uppercase
  profileTypesLst = profileTypesLst.map(function (element) {
    return element.toUpperCase();
  });

  return profileTypesLst;
}

function updateLegend() {
  // Convert the string to a list separated by commas
  let currentProfileLegendData = $('.component-legend-group-item')
    .text()
    .trim()
    .replace(/\s+/g, ',')
    .split(',');

  let allProfileTypes = fetchVisibleProfileTypes();

  // Find the profile types that have been removed
  let removedProfileTypes = currentProfileLegendData.filter(
    (element) => !allProfileTypes.includes(element)
  );

  // Remove the profile type legend item if profile record is deleted
  if (removedProfileTypes.length) {
    removedProfileTypes.forEach((element) => {
      $('.component-legend-group-item:contains(' + element + ')').remove();
    });
  }
}

function toTitleCase(str) {
  return str.replace(/(?:^|\s)\w/g, function (match) {
    return match.toUpperCase();
  });
}
