from functools import wraps

import redis
from django.conf import settings

import celery
from common.dal.copo_da import Stats
from common.repositories.ena.checklists import (
    EnaChecklistHandler,
    EnaReadChecklistHandler,
)
from common.repositories.ena.read_platforms import EnaReadPlatformHandler
from common.repositories.ena.synchroniser import EnaRecordSynchroniser
from common.repositories.ena.upload.file_transfer import (
    housekeep_local_uploads,
    prune_transfer_milestones,
)
from common.schemas.schema_handlers.update import update_all_schemas
from common.utils.helpers import safe_execute
from common.utils.housekeep_test_submissions import housekeep_test_submissions
from common.utils.logger import logger
from src.celery import app

from .models import ViewLock
from .utils import deactivate_expired_banners

REDIS_CLIENT = redis.Redis(
    host=settings.SESSION_REDIS_HOST, port=settings.SESSION_REDIS_PORT
)


def only_one(fun=None, key="", timeout=1800):
    def actual_only_one(fun):
        """Enforce only one celery task at a time."""

        @wraps(fun)
        def inner_func(self, *args, **kwargs):
            ret_value = None
            have_lock = False
            lock = REDIS_CLIENT.lock(key, timeout=timeout)
            try:
                have_lock = lock.acquire(blocking=False)
                if have_lock:
                    return fun(self, *args, **kwargs)
                else:
                    logger.log(
                        "quit the task "
                        + fun.__name__
                        + " as the previous one is still running"
                    )
            finally:
                if have_lock:
                    try:
                        lock.release()
                    except Exception as e:
                        logger.log(f"{fun.__name__} : {e}")

        return inner_func

    return actual_only_one


class CopoBaseClassForTask(celery.Task):
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        logger.error('{0!r} failed: {1!r}'.format(task_id, exc))
        logger.error(einfo)


@app.task(bind=True, base=CopoBaseClassForTask)
def update_stats(self):
    logger.debug("Running update_stats")
    Stats().update_stats()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def poll_expired_viewlocks(self):
    logger.debug("Running poll_expired_viewlocks")
    ViewLock().remove_expired_locks()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def process_housekeeping(self):
    """
    housekeep log files
    """
    logger.debug("Running housekeep_log_files")
    safe_execute(logger.housekeep_log_files)

    """
    housekeep local uploads
    """
    logger.debug("Running housekeep_local_uploads")
    safe_execute(housekeep_local_uploads)

    """
    housekeep synchronisation reports
    """
    logger.debug("Running housekeeping remove_old_synced_reports")
    safe_execute(EnaRecordSynchroniser().remove_old_synced_reports)

    """
    housekeep test submissions
    
    Remove submissions made on the local, demo and development 
    instances of COPO after a certain period
    """
    logger.debug("Running housekeep_test_submissions")
    safe_execute(housekeep_test_submissions)

    """
    housekeep data file transfer milestones/notifications
    """
    logger.debug("Running housekeeping prune_transfer_milestones")
    safe_execute(prune_transfer_milestones)

    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def update_ena_checklist(self):
    logger.debug("Running update_ena_checklist")
    EnaChecklistHandler().update_checklist()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def update_ena_read_checklist(self):
    logger.debug("Running update_ena_read_checklist")
    EnaReadChecklistHandler().update_checklist()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def update_ena_read_platform(self):
    logger.debug("Running update_ena_read_platform")
    EnaReadPlatformHandler().update_platform()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def update_manifest_schemas(self):
    logger.debug("Running update_manifest_schemas")
    update_all_schemas()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def process_expired_banners(self):
    logger.debug("Running process_expired_banners")
    deactivate_expired_banners()
    return True
