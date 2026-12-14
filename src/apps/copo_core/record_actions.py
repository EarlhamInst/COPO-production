'''
Record actions that apps add to the shared component pages.

A record action is a task posted to `copo_forms` e.g. a button on a
schema page that submits the selected records to a service. COPO's
own actions are listed in `copo_forms`. An app adds its own from its
`AppConfig.ready()`:

    from src.apps.copo_core.record_actions import register_record_action

    def submit_to_service(broker):
        # `broker` is the request's `BrokerDA`: it holds `profile_id`,
        # `request_dict` (the posted data) and `context`
        broker.context['action_feedback'] = {'status': 'success', 'message': 'Submitted'}
        return broker.context

    register_record_action('submit_to_service', submit_to_service)
'''

RECORD_ACTIONS = {}


def register_record_action(name, handler):
    '''Registers `handler(broker)` to run when the task `name` is posted
    to `copo_forms`. It returns the context sent back to the page.
    Registering a name twice replaces the earlier handler.
    '''
    if not callable(handler):
        raise TypeError(f'The handler for record action {name!r} must be callable')
    RECORD_ACTIONS[name] = handler


def get_record_action(name):
    '''The handler registered for `name`, or None'''
    return RECORD_ACTIONS.get(name)
