'''Hooks that let a profile type change how shared pages and tasks behave.

Shared code (e.g. the Samples page and the broker) calls the hooks of a
profile's type rather than checking for particular profile types itself:

    hooks = get_profile_type_hooks(profile.get('type'))
    result = hooks.check_sample_submission(profile, sample_ids)

`ProfileTypeHooks` holds the default behaviour which changes nothing. A
profile type that needs something different subclasses it, overrides only the
hooks it needs and registers it in its app's `AppConfig.ready()`:

    from src.apps.copo_core.profile_type_hooks import register_profile_type_hooks

    register_profile_type_hooks('my_type', MyProfileTypeHooks)

so that this module doesn't import the apps that extend it.
'''

from django.utils.module_loading import import_string

SUCCESS = {'status': 'success', 'message': ''}

# Profile types whose hooks differ from the defaults, as {profile type: hooks
# class or its dotted path}. Apps add to it with `register_profile_type_hooks`
PROFILE_TYPE_HOOKS = {}


def register_profile_type_hooks(profile_type, hooks_class):
    '''Use `hooks_class` (a `ProfileTypeHooks` subclass or its dotted path) for
    the profiles of `profile_type`. Call it in the app's `AppConfig.ready()`.'''
    PROFILE_TYPE_HOOKS[str(profile_type).lower().strip()] = hooks_class


class ProfileTypeHooks:
    '''The default hooks, used by profile types not in `PROFILE_TYPE_HOOKS`.

    `request_data` is the request's GET or POST data (a dict-like object).
    Checks return `{'status': 'success' | 'warning' | 'error', 'message': ...}`.
    '''

    # --- Work profiles page ---

    def can_create_profile(self, user):
        '''Checks whether users can create profiles for the profile type. The profile type is
        only offered to users who can. Users that a profile is shared with
        can only work on it.'''
        return True

    def get_profile_card_fields(self):
        '''Profile fields that `get_profile_card` reads.

        The Work profiles page only loads the fields that every card shows so,
        any others that a profile type's card needs have to be listed here.
        '''
        return []

    def get_profile_card(self, profile):
        '''Extra details for the profile's card on the Work profiles page.

        Returns a dict with:
        - `details`: rows added to the card's 'View more details' popover,
          each `{'label', 'value', 'id' (optional), 'url' (optional)}`
        - `data_attributes`: `data-*` attributes added to the card (without the
          'data-' prefix) e.g. for the card's action buttons to read
        '''
        return {'details': [], 'data_attributes': {}}

    def get_profile_page_scripts(self):
        '''JavaScript files that the Work profiles page loads for the profile type
        e.g. for its cards' action buttons, as paths for `{% static %}`.'''
        return []

    # --- Samples page ---

    def get_sample_page_context(self, profile):
        '''Extra template context for the Samples page.

        Known keys:
        - `manifest_group`: a dropdown menu that chooses what a sample manifest
          is for. `{'param': <request parameter>, 'label': ..., 'options':
          [{'value', 'text', 'is_default'}]}`. The chosen value is sent with
          the blank manifest download, its check and the manifest upload.
        - `use_profile_blank_manifest`: True if the blank sample manifest is
          generated for the profile (see `get_blank_sample_manifest_row_limit`)
          rather than downloaded as the checklist's standard template.
        '''
        return {}

    def check_blank_sample_manifest(self, profile, request_data):
        # Whether a blank sample manifest can be downloaded
        return SUCCESS

    def get_blank_sample_manifest_row_limit(self, profile, request_data):
        '''How many rows of a blank sample manifest can be filled in.

        Returns `(row_count, error_message)`. A `row_count` of `None`
        means no limit. A non-empty `error_message` stops the download.
        '''
        return None, ''

    def prepare_sample_upload(self, profile, request_data):
        '''Get ready to validate an uploaded sample manifest.

        Returns a dict with:
        - `validators`: extra validator classes for the manifest
        - `new_sample_fields`: fields to set on the samples it creates
        - `error`: a message that stops the upload, if not empty
        '''
        return {'validators': [], 'new_sample_fields': {}, 'error': ''}

    def check_sample_submission(self, profile, sample_ids):
        # Whether the selected samples can be submitted
        return SUCCESS

    # --- Sharing profiles ---

    def join_shared_profile(self, profile, token):
        '''Adds the current user to a profile that was shared with them by
        email. `token` comes from the link in the email. Profile types that
        can't be joined this way return an error.
        '''
        return {
            'status': 'error',
            'message': 'Sorry, you are not authorised to create an account to join this profile',
        }

    # --- LIMS ---

    def submit_lims_manifest(self, profile, study_id):
        '''Submits the profile's manifest for `study_id` to a laboratory
        information management system (LIMS). Profile types without a LIMS
        return an error.
        '''
        return {
            'status': 'error',
            'message': 'Profiles of this type are not linked to a LIMS so, nothing was submitted.',
        }

    # --- Manifest validation ---

    def get_linked_biosamples(self, profile):
        '''A manifest's BioSample accessions are checked against the samples 
        submitted under the profile. Each biosample listed is accepted and its
        `taxon_id` and `scientific_name` are checked.
        '''
        return []

    def get_missing_value_message(self, component, field_name):
        '''The error shown when a mandatory value is missing from a manifest's
        `component` worksheet. An empty string means the standard message,
        which names the worksheet, column and row.
        '''
        return ''


def get_profile_type_hooks(profile_type):
    hooks_class = PROFILE_TYPE_HOOKS.get(
        str(profile_type or '').lower().strip(), ProfileTypeHooks
    )
    if isinstance(hooks_class, str):
        hooks_class = import_string(hooks_class)
    return hooks_class()


def get_all_profile_card_fields():
    '''The profile fields that the cards of any profile type read.

    The Work profiles page loads profiles of several types in one query, before
    their types are known so, it loads the fields that any type's card needs.
    '''
    hooks = [ProfileTypeHooks()] + [
        get_profile_type_hooks(profile_type) for profile_type in PROFILE_TYPE_HOOKS
    ]
    return sorted({field for hook in hooks for field in hook.get_profile_card_fields()})


def get_all_profile_page_scripts():
    '''The JavaScript files that the Work profiles page loads for any profile type.

    The page shows profiles of several types so, it loads the scripts of every
    type, each once and in the order the types were registered.
    '''
    scripts = []
    for profile_type in PROFILE_TYPE_HOOKS:
        for script in get_profile_type_hooks(profile_type).get_profile_page_scripts():
            if script not in scripts:
                scripts.append(script)
    return scripts
