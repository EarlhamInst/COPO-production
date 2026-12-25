'''Unit tests for choosing the Webin account of a submission to ENA.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_accounts.py
'''

from unittest import mock

import pytest

from common.repositories import base
from common.repositories.ena import accounts

COPO_USER = 'Webin-1@copo.example.org'
STUDY = 'PRJEB1'
COPO = {'webin_user': COPO_USER, 'submitter': None}


def login(name):
    return {
        'webin_user': f'{name}@example.org',
        'user_token': name,
        'webin_domain': 'example.org',
        'password': f'pw-{name}',
    }


LOGIN_A, LOGIN_B = login('Webin-A'), login('Webin-B')
A = {'webin_user': LOGIN_A['webin_user'], 'submitter': 1}


@pytest.fixture(autouse=True)
def copo():
    '''COPO with its saved logins, and ENA with the account that owns each record.'''
    state = mock.Mock(logins={1: LOGIN_A, 2: LOGIN_B}, owners={}, status=200)

    def resolve_for_submission(sub, repo_key):
        if not sub.get('submitter'):
            return None
        if sub.get('credential_source') == 'copo_default':
            return {'webin_user': COPO_USER}
        return state.logins.get(sub['submitter']) or {'webin_user': COPO_USER}

    def get(url, user, password, **kwargs):
        state.asked.append(user)
        owned = state.owners.get(url.split('/')[-1]) == user
        response = mock.Mock(status_code=state.status)
        response.json.return_value = [{'report': {}}] if owned else []
        return response

    state.asked = []
    env = {
        'WEBIN_USER': COPO_USER,
        'WEBIN_USER_PASSWORD': 'secret',
        'ENA_ENDPOINT_REPORT': 'https://ena.example.org/report/',
    }
    with mock.patch.object(accounts, 'get_env', side_effect=env.get), mock.patch.object(
        accounts, 'logger'
    ), mock.patch.object(
        accounts.ena_requests, 'get', side_effect=get
    ), mock.patch.object(
        accounts, 'Profile'
    ) as profile, mock.patch.object(
        accounts, 'CopoGroup'
    ) as group, mock.patch.object(
        accounts, 'Submission'
    ) as submission, mock.patch.object(
        base,
        'load_user_credentials',
        side_effect=lambda user, key: state.logins.get(user),
    ), mock.patch.object(
        base, 'resolve_for_submission', side_effect=resolve_for_submission
    ):
        profile.return_value.get_record.return_value = {'user_id': 1}
        group.return_value.get_member_ids_of_profile.return_value = ['2']
        state.save = submission.return_value.save_ena_account
        yield state


def submission(submitter, account=None, **fields):
    '''A submission by user `submitter`, with a study if `account` is given.'''
    sub = {'_id': 'sub1', 'profile_id': 'p1', 'submitter': submitter, **fields}
    if account:
        sub['accessions'] = {'project': [{'accession': STUDY}]}
        sub['ena_accounts'] = {STUDY: account}
    return sub


def used(credentials):
    return credentials['user_token'] if credentials else 'copo'


# --- Which account ---


@pytest.mark.parametrize(
    'submitter, account, expected',
    [
        (1, None, 'Webin-A'),
        (3, None, 'copo'),  # User 3 has not saved a login
        (None, None, 'copo'),
        (2, COPO, 'copo'),
        (1, A, 'Webin-A'),
        (2, A, 'Webin-A'),
        (3, A, 'Webin-A'),
    ],
    ids=[
        'new study, own login',
        'new study, no login',
        'new study, no submitter',
        "COPO's study",
        "A's study, by A",
        "A's study, by B",
        "A's study, by someone without a login",
    ],
)
def test_the_account_that_registered_the_study_is_used(submitter, account, expected):
    assert used(accounts.resolve(submission(submitter, account))) == expected


def test_a_study_stays_with_its_account_if_copos_is_chosen_later():
    sub = submission(1, A, credential_source='copo_default')

    assert used(accounts.resolve(sub)) == 'Webin-A'


def test_each_study_of_a_profile_has_its_own_account():
    sub = submission(2, COPO)
    sub['ena_accounts']['PRJEB2'] = A

    assert used(accounts.resolve(sub, study=STUDY)) == 'copo'
    assert used(accounts.resolve(sub, study='PRJEB2')) == 'Webin-A'
    assert used(accounts.resolve(sub, study='')) == 'Webin-B'  # A new study


def test_samples_registered_without_a_study_decide_the_account():
    sub = submission(2)
    sub['accessions'] = {'sample': [{'sample_accession': 'ERS1', 'sample_alias': 'x'}]}
    sub['ena_accounts'] = {accounts.SAMPLES: A}

    assert used(accounts.resolve(sub)) == 'Webin-A'


def test_samples_keep_their_account_if_the_study_has_another():
    sub = submission(2, COPO)
    sub['accessions']['sample'] = [{'sample_accession': 'ERS1', 'sample_alias': 'x'}]
    sub['ena_accounts'][accounts.SAMPLES] = A

    assert used(accounts.resolve(sub)) == 'copo'
    assert used(accounts.resolve(sub, samples_first=True)) == 'Webin-A'


def test_samples_registered_elsewhere_do_not_decide_the_account():
    sub = submission(2)
    sub['accessions'] = {'sample': [{'sample_accession': 'ERS1'}]}

    assert used(accounts.resolve(sub)) == 'Webin-B'


# --- The account's login is not available ---


@pytest.mark.parametrize('login_now', [None, LOGIN_B], ids=['deleted', 'other account'])
def test_nothing_is_sent_if_the_accounts_login_is_missing(copo, login_now):
    copo.logins[1] = login_now

    with pytest.raises(accounts.EnaAccountError, match='Webin-a'):
        accounts.resolve(submission(2, A))


def test_an_unreadable_login_is_not_replaced_by_copos():
    with mock.patch.object(
        base, 'resolve_for_submission', side_effect=ValueError('cannot decrypt')
    ), pytest.raises(accounts.EnaAccountError, match='could not be read'):
        accounts.resolve(submission(1))


# --- Studies from before the account was saved ---


def older(submitter):
    return {**submission(submitter, COPO), 'ena_accounts': {}}


@pytest.mark.parametrize(
    'owner, account, expected',
    [('Webin-1', COPO, 'copo'), ('Webin-A', A, 'Webin-A')],
    ids=['copo', 'user'],
)
def test_ena_is_asked_who_owns_an_older_study(copo, owner, account, expected):
    copo.owners[STUDY] = owner

    assert used(accounts.resolve(older(2))) == expected
    copo.save.assert_called_once_with('sub1', STUDY, account)


def test_copo_is_asked_about_first(copo):
    copo.owners[STUDY] = 'Webin-1'

    accounts.resolve(older(2))

    assert copo.asked == ['Webin-1']


def test_a_study_that_no_one_owns_uses_the_submitters_account(copo):
    # e.g. deleted by ENA's test service. Nothing is saved.
    assert used(accounts.resolve(older(2))) == 'Webin-B'
    copo.save.assert_not_called()


@pytest.mark.parametrize('status', [401, 500, 503])
def test_nothing_is_sent_or_saved_if_ena_cannot_be_asked(copo, status):
    copo.status = status

    with pytest.raises(accounts.EnaAccountCheckError, match=STUDY):
        accounts.resolve(older(2))
    copo.save.assert_not_called()


def test_web_pages_do_not_wait_for_ena(copo):
    assert accounts.resolve(older(2), look_up=False) is None
    assert copo.asked == []


# --- Saving the account ---


def test_saved_accounts_have_no_password():
    collection = mock.Mock()

    accounts.remember(collection, 'sub1', STUDY, {**LOGIN_A, 'submitter': 1})

    collection.update_one.assert_called_once_with(
        {'_id': 'sub1'}, {'$set': {f'ena_accounts.{STUDY}': A}}
    )


def test_a_user_who_saved_copos_own_login_uses_copos_account():
    assert accounts.account_of({'webin_user': COPO_USER, 'submitter': 1}) == COPO
