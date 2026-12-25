'''
`get_tol_profile_types()` lists the Tree of Life profile types
i.e. ASG, DTOL, DTOLENV, and ERGA from the `ProfileType` table
and falls back to `DEFAULT_TOL_PROFILE_TYPES` when the
table has none (which can be the case before
`setup_profile_types` has run).

To execute these tests, run: $ pytest test/unit/utils/test_tol_profile_types.py
'''

from unittest import mock

from common.utils import helpers


def _tol_profile_types(types_in_table, **kwargs):
    profile_type = mock.Mock()
    profile_type.objects.filter.return_value.values_list.return_value = types_in_table

    with mock.patch(
        'src.apps.copo_core.models.ProfileType', profile_type
    ), mock.patch.object(helpers, 'logger') as logger:
        types = helpers.get_tol_profile_types(**kwargs)

    # the fallback to the default list is logged as a warning
    if not types_in_table:
        logger.log.assert_called_once()
        assert logger.log.call_args.kwargs['level'] == helpers.Loglvl.WARNING

    return types


def test_the_profile_types_come_from_the_table():
    assert _tol_profile_types(['dtol', 'erga']) == ['dtol', 'erga']


def test_dtolenv_can_be_left_out():
    types = ['asg', 'DTOLENV', 'erga']

    assert _tol_profile_types(types, include_dtolenv=False) == ['asg', 'erga']


def test_the_profile_types_can_be_uppercase():
    assert _tol_profile_types(['asg'], is_uppercase=True) == ['ASG']


def test_the_default_list_is_used_when_the_table_is_empty():
    assert _tol_profile_types([]) == ['asg', 'dtol', 'dtolenv', 'erga']


def test_the_default_list_can_leave_out_dtolenv_in_uppercase():
    types = _tol_profile_types([], is_uppercase=True, include_dtolenv=False)

    assert types == ['ASG', 'DTOL', 'ERGA']
