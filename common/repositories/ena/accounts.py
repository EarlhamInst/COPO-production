'''Which Webin account to use for a submission to ENA.

ENA only lets the account that registered a study or sample change it, release it or
add to it. So whichever account registered a profile's study is used for everything
that is submitted to that study afterwards, whoever submits it:

- A study that is registered by COPO stays with COPO's account, even if the
  submitter has saved a Webin login of their own.
- A study that is registered by user A stays with A's account. If A shared the profile with
  B, then B's submissions are sent from A's account too.
- If nothing is registered yet, the submitter's account is used or COPO's if
  they have not saved a login.

The account is saved in `ena_accounts` on the submission record when ENA accepts a
study or sample. The keys are study accessions because a profile can have several
studies (e.g. single-cell), and SAMPLES for samples registered without a study. DToL
specimens can be used by many profiles, so theirs is saved on the specimen (`Source`).

A saved account has no password in it: {'webin_user': ..., 'submitter': COPO user ID}.
For records from before accounts were saved, ENA is asked who owns them.

In this module, credentials of None mean COPO's account.
'''

from common.dal.copo_da import CopoGroup
from common.dal.profile_da import Profile
from common.dal.submission_da import Submission
from common.repositories import base as credential_resolver
from common.repositories.ena import webin_requests as ena_requests
from common.repositories.ena.validation_messages import MESSAGES
from common.utils.helpers import get_env
from common.utils.logger import logger

SAMPLES = 'samples'  # The key in `ena_accounts` for a profile's samples
LOOKUP_TIMEOUT = (10, 60)  # Seconds to wait for connection and response


class EnaAccountError(Exception):
    '''The account that has to be used is not available'''


class EnaAccountCheckError(EnaAccountError):
    '''ENA could not be asked who owns a record'''


def _token(webin_user):
    return (webin_user or '').split('@')[0].strip().lower()


def _is_copo(webin_user):
    return _token(webin_user) == _token(get_env('WEBIN_USER'))


def account_of(credentials):
    # The account to save for something that was submitted with `credentials`.
    if not credentials or _is_copo(credentials['webin_user']):
        return dict(webin_user=get_env('WEBIN_USER'), submitter=None)
    return dict(
        webin_user=credentials['webin_user'], submitter=credentials.get('submitter')
    )


def credentials_for(account):
    # The credentials of a saved account or None for COPO's.
    if not account or _is_copo(account['webin_user']):
        return None
    credentials = _load_login(account.get('submitter'))
    if not credentials or _token(credentials['webin_user']) != _token(
        account['webin_user']
    ):
        raise EnaAccountError(
            MESSAGES['ena_account_login_missing'].format(
                webin_user=_token(account['webin_user']).capitalize()
            )
        )
    return credentials


def _load_login(user_id):
    if not user_id:
        return None
    try:
        credentials = credential_resolver.load_user_credentials(user_id, 'ena')
    except Exception as e:
        logger.exception(e)
        raise EnaAccountError(MESSAGES['validation_msg_webin_login_unavailable'])
    return {**credentials, 'submitter': user_id} if credentials else None


def _submitters_credentials(sub):
    try:
        credentials = credential_resolver.resolve_for_submission(sub, 'ena')
    except Exception as e:
        logger.exception(e)
        raise EnaAccountError(MESSAGES['validation_msg_webin_login_unavailable'])
    if not credentials or _is_copo(credentials['webin_user']):
        return None
    return {**credentials, 'submitter': sub['submitter']}


def remember(collection, submission_id, key, credentials):
    # Save the account that ENA accepted a study (its accession) or SAMPLES from
    if key:
        collection.update_one(
            {'_id': submission_id},
            {'$set': {f'ena_accounts.{key}': account_of(credentials)}},
        )


def _registered(sub, study, samples_first):
    # Return (key, ENA report, accession) of what decides the account or None.
    if study is not None:
        return (study, 'projects', study) if study else None

    accessions = sub.get('accessions') or dict()
    project = next(iter(accessions.get('project') or []), dict()).get('accession')
    
    # Only samples that is registered for this profile will have an alias. The others were
    # registered elsewhere or are DToL samples, whose account is on their specimen.
    sample = next(
        (
            s['sample_accession']
            for s in accessions.get('sample') or []
            if s.get('sample_alias') and s.get('sample_accession')
        ),
        None,
    )
    found = [
        (project, 'projects', project) if project else None,
        (SAMPLES, 'samples', sample) if sample else None,
    ]
    if samples_first:
        found.reverse()
    return next((f for f in found if f), None)


def resolve(sub, study=None, samples_first=False, look_up=True):
    '''Return the credentials to submit with or None for COPO's.

    :param sub: submission record with the fields in submission_da.ACCOUNT_FIELDS
    :param study: accession of the study to submit to, or '' for a new one. None uses
        the profile's study.
    :param samples_first: use the account of the profile's samples if they are not
        registered under the same account as its study
    :param look_up: if False, do not ask ENA who owns a study; assume it's COPO
    '''
    registered = _registered(sub, study, samples_first)
    if not registered:
        return _submitters_credentials(sub)

    key, report, accession = registered
    account = (sub.get('ena_accounts') or dict()).get(key)
    if not account:
        if not look_up:
            return None
        account = find_owner(report, accession, sub.get('submitter'), sub['profile_id'])
        if not account:
            # e.g. ENA's test service deletes its records every day
            logger.error(f'No known Webin account has {accession} at ENA')
            return _submitters_credentials(sub)
        Submission().save_ena_account(sub['_id'], key, account)
    return credentials_for(account)


def find_owner(report, accession, submitter, profile_id):
    '''Ask ENA which account registered a record - COPO's or that of someone who can
    submit to the profile. Returns None if it is none of them.

    :param report: ENA's report service for the type of record e.g. 'projects'
    '''
    copo = (get_env('WEBIN_USER').split('@')[0], get_env('WEBIN_USER_PASSWORD'))
    if _owns(report, accession, *copo):
        return account_of(None)

    is_unsure = False
    
    for user_id in _profile_users(submitter, profile_id):
        try:
            credentials = _load_login(user_id)
            if credentials and _owns(
                report, accession, credentials['user_token'], credentials['password']
            ):
                return account_of(credentials)
        except EnaAccountError:
            is_unsure = True
            
    if is_unsure:
        raise EnaAccountCheckError(
            MESSAGES['ena_account_check_failed'].format(accession=accession)
        )
    return None


def _owns(report, accession, user, password):
    # ENA's report service only returns the records of the account that asks
    try:
        response = ena_requests.get(
            f"{get_env('ENA_ENDPOINT_REPORT')}{report}/{accession}",
            user,
            password,
            params={'format': 'json'},
            timeout=LOOKUP_TIMEOUT,
        )
        if response.status_code == 200:
            return bool(response.json())
        if response.status_code in (204, 404):
            return False
        logger.error(f'ENA returned HTTP {response.status_code} for {accession}')
    except Exception as e:
        logger.error(f'Could not ask ENA about {accession}: {type(e).__name__}')
    raise EnaAccountCheckError(
        MESSAGES['ena_account_check_failed'].format(accession=accession)
    )


def _profile_users(submitter, profile_id):
    # IDs of the submitter, the profile's owner and those it is shared with
    profile = Profile().get_record(profile_id)
    users = [submitter, profile.get('user_id') if isinstance(profile, dict) else None]
    users.extend(CopoGroup().get_member_ids_of_profile(profile_id))
    return list(dict.fromkeys(int(user) for user in users if user))
