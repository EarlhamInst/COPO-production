'''Unit tests for the Celery beat schedule.

A scheduled task that does not exist is sent to the workers each time it is
due and is then discarded with an error.

To execute these tests, run: $ pytest test/unit/copo_core/test_celery_schedule.py
'''

import pytest

from src.celery import app

app.loader.import_default_modules()


@pytest.mark.parametrize('name', app.conf.beat_schedule)
def test_every_scheduled_task_exists(name):
    assert name.isidentifier()
    assert app.conf.beat_schedule[name]['task'] in app.tasks
