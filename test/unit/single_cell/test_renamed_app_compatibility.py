"""
The shared schema app was renamed from `copo_single_cell_submission` to
`copo_schema_submission`. Saved URL names and queued task names that use
the old name still work.
"""

from django.urls import reverse

from src.celery import app


def test_a_saved_reverse_url_with_the_old_namespace_still_reverses():
    kwargs = {'ui_component': 'singlecell', 'profile_id': 'abc123'}

    old = reverse('copo_single_cell_submission:copo_schema_component', kwargs=kwargs)

    assert old == reverse('copo_schema_submission:copo_schema_component', kwargs=kwargs)
    assert old.startswith('/copo/schemas/')


def test_the_old_task_names_are_still_registered():
    import src.apps.copo_schema_submission.tasks  # noqa: F401

    for name in (
        'process_zenodo_submission',
        'process_ena_submission',
        'update_zenodo_submission_pending',
        'process_asyn_analysis_submission_receipt',
    ):
        assert f'src.apps.copo_schema_submission.tasks.{name}' in app.tasks
        assert f'src.apps.copo_single_cell_submission.tasks.{name}' in app.tasks


def test_the_beat_schedule_uses_registered_task_names():
    import src.apps.copo_schema_submission.tasks  # noqa: F401
    from src.celery import app as celery_app

    for entry in celery_app.conf.beat_schedule.values():
        if 'copo_schema_submission' in entry['task']:
            assert entry['task'] in celery_app.tasks
