"""
The shared schema app was renamed from `copo_single_cell_submission` to
`copo_schema_submission`. Celery beat must only schedule task names that
the renamed app registers.

To execute these tests, run: $ pytest test/unit/schema_submission/test_renamed_app_compatibility.py
"""


def test_the_beat_schedule_uses_registered_task_names():
    import src.apps.copo_schema_submission.tasks  # noqa: F401
    from src.celery import app as celery_app

    for entry in celery_app.conf.beat_schedule.values():
        if 'copo_schema_submission' in entry['task']:
            assert entry['task'] in celery_app.tasks
