from common.utils.logger import logger
from src.apps.copo_core.tasks import CopoBaseClassForTask
from src.celery import app

from .utils import ena_assembly as enaAssembly


@app.task(bind=True, base=CopoBaseClassForTask)
def process_assembly_submission(self):
    logger.debug("Running process_assembly_submission")
    enaAssembly.process_assembly_pending_submission()
    return True


@app.task(bind=True, base=CopoBaseClassForTask)
def update_assembly_submission_pending(self):
    logger.debug("Running update_assembly_submission_pending")
    enaAssembly.update_assembly_submission_pending()
    return True
