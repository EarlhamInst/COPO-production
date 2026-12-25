'''
To execute these tests, run: $ pytest test/unit/copo_core/test_view_lock.py
'''

from datetime import timedelta
from unittest import mock

import pytest
from django.utils import timezone

from src.apps.copo_core import models
from src.apps.copo_core.models import ViewLock


@pytest.mark.parametrize('minutes, is_locked', [(4, True), (6, False)])
def test_view_lock_of_another_user_expires_after_five_minutes(minutes, is_locked):
    lock = mock.Mock(user='A', timeLocked=timezone.now() - timedelta(minutes=minutes))

    with (
        mock.patch.object(ViewLock, 'objects') as objects,
        mock.patch.object(models, 'get_current_user', return_value='B'),
        mock.patch.object(ViewLock, 'lock_view') as lock_view,
    ):
        objects.filter.return_value.get.return_value = lock
        assert ViewLock().is_view_locked_create('/url') is is_locked

    assert lock.delete.called is not is_locked
    assert lock_view.called is not is_locked


def test_view_lock_time_has_a_timezone():
    # A time without one would be read as UK time, an hour out in the summer
    lock = mock.Mock(user='A', timeLocked=None)

    with (
        mock.patch.object(ViewLock, 'objects') as objects,
        mock.patch.object(models, 'get_current_user', return_value='A'),
    ):
        objects.filter.return_value.get.return_value = lock
        assert ViewLock().is_view_locked_create('/url') is False

    assert timezone.is_aware(lock.timeLocked)
