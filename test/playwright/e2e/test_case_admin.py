'''Test assigning users to Django groups, sequencing centres and 
associated profile types on the Django admin site.

Each test adds its users, sequencing centre and associated profile type

To execute these tests, run: $ test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_admin.py
Add `--headed` to run them live i.e. see the tests live.
'''

import secrets
from types import SimpleNamespace

import pytest
from playwright.sync_api import expect

from test.playwright.e2e.utils.helpers import (
    dismiss_onboarding_modals,
    dismiss_tour_if_present,
    fill_and_submit_login_form,
    query_django_shell,
    run_django_shell,
)

ACCEPT_REJECT_URL = '/copo/dtol_submission/accept_reject_sample/'


@pytest.fixture
def accounts():
    suffix = secrets.token_hex(4)
    names = SimpleNamespace(
        admin=f'playwright_admin_{suffix}',
        user=f'playwright_user_{suffix}',
        password=secrets.token_urlsafe(16),
        centre=f'PLAYWRIGHT_CENTRE_{suffix.upper()}',
        associated_type=f'PLAYWRIGHT_TYPE_{suffix.upper()}',
    )
    run_django_shell(
        'from django.contrib.auth.models import User\n'
        'from src.apps.copo_core.models import AssociatedProfileType, SequencingCentre\n'
        f'User.objects.create_superuser({names.admin!r}, "{names.admin}@example.invalid", {names.password!r})\n'
        f'User.objects.create_user({names.user!r}, "{names.user}@example.invalid", {names.password!r})\n'
        f'SequencingCentre().create_sequencing_centre({names.centre!r}, {names.centre!r}, {names.centre!r})\n'
        f'AssociatedProfileType().create_associated_profile_type({names.associated_type!r}, {names.associated_type!r}, is_approval_required=True)\n'
    )
    yield names
    run_django_shell(
        'from django.contrib.auth.models import User\n'
        'from src.apps.copo_core.models import AssociatedProfileType, SequencingCentre\n'
        f'User.objects.filter(username__in=({names.admin!r}, {names.user!r})).delete()\n'
        f'SequencingCentre.objects.filter(name={names.centre!r}).delete()\n'
        f'AssociatedProfileType.objects.filter(name={names.associated_type!r}).delete()\n'
    )


@pytest.fixture
def admin_page(new_context, accounts):
    # Not the `page` fixture as that is logged in as the browser test user
    page = new_context().new_page()
    page.goto('/admin/login/?next=/admin/')
    page.fill('#id_username', accounts.admin)
    page.fill('#id_password', accounts.password)
    page.click('input[type=submit]')
    expect(page.locator('#user-tools')).to_be_visible()
    return page


@pytest.fixture
def user_page(new_context, accounts):
    page = new_context().new_page()
    fill_and_submit_login_form(page, accounts.user, accounts.password)
    page.wait_for_load_state('networkidle')
    page.goto('/copo')
    dismiss_tour_if_present(page)
    dismiss_onboarding_modals(page)
    return page


def open_record(page, model, name):
    page.goto('/admin/')
    page.click(f'#content-main tr.model-{model} th a')
    page.click(f'#result_list a:text-is("{name}")')


def save_record(page):
    page.click('input[name=_save]')
    expect(page.locator('.messagelist')).to_contain_text('changed successfully')


def assign_groups(page, username, groups):
    open_record(page, 'user', username)
    for group in groups:
        page.select_option('#id_groups_from', label=group)
        page.click('#id_groups_add, #id_groups_add_link')
    save_record(page)


def assign_user(page, model, name, username):
    open_record(page, model, name)
    page.select_option('#id_users', label=username)
    save_record(page)

    open_record(page, model, name)
    expect(page.locator('#id_users option:checked')).to_have_text([username])


def test_assigning_a_group_gives_access_to_its_profile_type(
    admin_page, user_page, accounts
):
    erga_option = user_page.locator('#profileType option[value="erga"]')
    expect(user_page.locator('#profileType option[value="biodata"]')).to_have_count(1)
    expect(erga_option).to_have_count(0)

    assign_groups(admin_page, accounts.user, ['erga_users'])

    user_page.reload()
    expect(erga_option).to_have_count(1)


def test_assigning_a_user_to_a_sequencing_centre(admin_page, accounts):
    assign_user(admin_page, 'sequencingcentre', accounts.centre, accounts.user)

    assert query_django_shell(
        'from src.apps.copo_core.models import SequencingCentre\n'
        f'result = list(SequencingCentre.objects.filter(users__username={accounts.user!r})'
        ".values_list('name', flat=True))"
    ) == [accounts.centre]


def test_assigning_a_user_to_an_associated_profile_type_lets_them_approve_for_it(
    admin_page, user_page, accounts
):
    assign_groups(admin_page, accounts.user, ['erga_users', 'erga_sample_managers'])
    approves_for = user_page.locator('#associated_profiles_type_approval_for')
    user_page.goto(ACCEPT_REJECT_URL)
    expect(approves_for).to_have_value('')

    assign_user(
        admin_page, 'associatedprofiletype', accounts.associated_type, accounts.user
    )

    user_page.reload()
    expect(approves_for).to_have_value(accounts.associated_type)
