'''Unit tests for the Celery task that updates each schema.

`update_manifest_schemas` in `copo_core` executes `update_all_schemas()`
which updates each schema in `settings.COPO_SCHEMA_URL` with its handler.
It runs daily and when a worker starts.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_update_manifest_schemas_task.py
'''

from unittest import mock

from src import celery as copo_celery
from src.apps.copo_core import tasks as core_tasks
from src.apps.copo_schema_submission import tasks as single_cell_tasks

TASK_NAME = 'src.apps.copo_core.tasks.update_manifest_schemas'


def test_task_is_registered_under_copo_core():
    assert TASK_NAME in copo_celery.app.tasks


def test_task_updates_all_schemas():
    with mock.patch.object(core_tasks, 'update_all_schemas') as update_all_schemas:
        assert core_tasks.update_manifest_schemas.apply().get() is True

    update_all_schemas.assert_called_once_with()


def test_task_is_scheduled_daily():
    entries = [
        e for e in copo_celery.app.conf.beat_schedule.values() if e['task'] == TASK_NAME
    ]

    assert len(entries) == 1
    assert entries[0]['schedule'].days == 1


def test_task_is_queued_when_a_worker_starts():
    with mock.patch.object(
        core_tasks.update_manifest_schemas, 'delay'
    ) as delay, mock.patch.object(
        core_tasks.update_ena_checklist, 'delay'
    ), mock.patch.object(
        core_tasks.update_ena_read_checklist, 'delay'
    ), mock.patch.object(
        core_tasks.update_ena_read_platform, 'delay'
    ):
        copo_celery.trigger_startup_lookups(sender=None)

    delay.assert_called_once_with()


def test_old_single_cell_schema_task_is_gone():
    assert not hasattr(single_cell_tasks, 'update_singlecell_schema')
    assert (
        'src.apps.copo_schema_submission.tasks.update_singlecell_schema'
        not in copo_celery.app.tasks
    )
    assert all(
        e['task']
        != 'src.apps.copo_schema_submission.tasks.update_singlecell_schema'
        for e in copo_celery.app.conf.beat_schedule.values()
    )
