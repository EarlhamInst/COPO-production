from common.utils.logger import logger
from src.apps.copo_core.tasks import CopoBaseClassForTask
from src.celery import app

from .utils.ena_tagged_sequence import EnaTaggedSequence


@app.task(bind=True, base=CopoBaseClassForTask)
def processing_pending_tagged_seq_submission(self):
    logger.debug("Running processing_pending_tagged_seq_submission")
    EnaTaggedSequence().processing_pending_tagged_seq_submission()
    return True
