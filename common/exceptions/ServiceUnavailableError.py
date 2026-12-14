class ServiceUnavailableError(Exception):
    '''Raised when a service that a task depends on (e.g. a LIMS) cannot be
    reached or fails. The message is shown to users so, it says which service
    failed and what it was doing.

    Apps subclass it for their own services (e.g. `LIMSUnavailable` in the
    EDP app) so that shared code can catch it without importing those apps.
    '''
