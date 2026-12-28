'''Linking BioSamples to batches of existing samples under EDP profiles.

A batch whose samples are already registered with ENA has no samples uploaded
in COPO. Instead, the BioSamples that its LIMS samples come from are linked to
it. A BioSample is linked either:

- from COPO: a sample with a BioSample accession in this profile or another
  profile that the user owns or that has been shared with them, or
- by its accession, which is looked up in ENA. Only public BioSamples can be
  found in ENA so, only they can be linked this way.

The linked BioSamples are saved on the batch (see `BATCH_LINKED_SAMPLES`), not
as COPO samples, so they are never submitted to ENA from COPO. Each of them is
offered in the dropdown menu of the batch's LIMS manifest and one BioSample can
be chosen for several LIMS samples.
'''

import re
import xml.etree.ElementTree as ET

import requests
from bson import ObjectId

from common.dal.profile_da import Profile
from common.dal.sample_da import Sample
from common.utils import helpers
from common.utils.helpers import get_env
from common.utils.logger import Logger

from .constants import (
    BATCH_ID,
    BATCH_LINKED_SAMPLES,
    BIOSAMPLE_ACCESSION,
    BIOSAMPLE_ACCESSION_REGEX,
    LINKED_DATE_LINKED,
    LINKED_SAMPLE_SOURCE,
    LINKED_SOURCE_COPO,
    LINKED_SOURCE_ENA,
    LINKED_SOURCE_PROFILE_ID,
    LINKED_SOURCE_SAMPLE_ID,
    PROFILE_NO_OF_SAMPLES,
    PROFILE_SAMPLE_BATCHES,
    PROFILE_TITLE,
    PROFILE_USER_ID,
    SCIENTIFIC_NAME,
    SECTION_ENA,
    SECTION_OTHER_PROFILES,
    SECTION_SHARED_PROFILES,
    SECTION_THIS_PROFILE,
    TAXON_ID,
)
from .sample_batches import (
    find_batch,
    get_linked_samples,
    get_sample_batches,
    is_existing_samples_batch,
)
from .validation_messages import MESSAGES

l = Logger()

# The name of a linked BioSample, shown next to its accession
LINKED_SAMPLE_NAME = 'sample_name'
ENA_LOOKUP_TIMEOUT_SECONDS = 15

_session = requests.Session()


class BiosampleNotFound(Exception):
    pass


class BiosampleLookupFailed(Exception):
    pass


def clean_accession(accession):
    return str(accession or '').strip().upper()


def split_accessions(text):
    '''The accessions entered by a user, in order and without duplicates.

    They can be separated by commas, semicolons, spaces or new lines.
    '''
    accessions = []
    for accession in re.split(r'[\s,;]+', str(text or '')):
        accession = clean_accession(accession)
        if accession and accession not in accessions:
            accessions.append(accession)
    return accessions


def is_biosample_accession(accession):
    return bool(re.match(BIOSAMPLE_ACCESSION_REGEX, clean_accession(accession)))


def lookup_biosample(accession):
    '''Look up a public BioSample in ENA.

    Uses the same ENA browser API as the check of BioSample accessions in
    uploaded manifests. Returns the sample's name, taxon ID and scientific
    name. Raises `BiosampleNotFound` if ENA does not have the sample, which
    is the case for private samples, and `BiosampleLookupFailed` if ENA
    could not be reached.
    '''
    accession = clean_accession(accession)
    try:
        response = _session.get(
            f"{get_env('ENA_BROWSER_SERVICE')}/xml/{accession}",
            timeout=ENA_LOOKUP_TIMEOUT_SECONDS,
        )
    except requests.RequestException as error:
        raise BiosampleLookupFailed(str(error)) from error

    if response.status_code in (requests.codes.not_found, requests.codes.bad_request):
        raise BiosampleNotFound(accession)
    if response.status_code != requests.codes.ok:
        raise BiosampleLookupFailed(f'ENA responded with {response.status_code}')

    try:
        sample = ET.fromstring(response.text).find('.//SAMPLE')
    except ET.ParseError as error:
        raise BiosampleLookupFailed(str(error)) from error
    if sample is None:
        raise BiosampleNotFound(accession)

    return {
        BIOSAMPLE_ACCESSION: accession,
        LINKED_SAMPLE_NAME: (sample.get('alias') or '').strip(),
        TAXON_ID: (sample.findtext('SAMPLE_NAME/TAXON_ID') or '').strip(),
        SCIENTIFIC_NAME: (sample.findtext('SAMPLE_NAME/SCIENTIFIC_NAME') or '').strip(),
    }


def _sample_field(sample, *fields):
    # Samples of other profile types name some fields in upper case e.g. TAXON_ID
    for field in fields:
        value = sample.get(field)
        if value not in (None, ''):
            return str(value).strip()
    return ''


def _describe_copo_sample(sample, profile):
    return {
        LINKED_SOURCE_SAMPLE_ID: str(sample['_id']),
        BIOSAMPLE_ACCESSION: clean_accession(sample.get(BIOSAMPLE_ACCESSION)),
        LINKED_SAMPLE_NAME: _sample_field(sample, 'name', 'SPECIMEN_ID'),
        TAXON_ID: _sample_field(sample, TAXON_ID, 'TAXON_ID'),
        SCIENTIFIC_NAME: _sample_field(sample, SCIENTIFIC_NAME, 'SCIENTIFIC_NAME'),
        LINKED_SOURCE_PROFILE_ID: str(profile['_id']),
        'profile_title': profile.get(PROFILE_TITLE, ''),
    }


def get_accessible_profiles(user_id):
    # The profiles that a user owns or that have been shared with them
    profiles = list(Profile().get_for_user(user=user_id) or [])
    profiles += list(Profile().get_shared_for_user(user=user_id) or [])
    unique_profiles = {}
    for profile in profiles:
        unique_profiles.setdefault(str(profile['_id']), profile)
    return list(unique_profiles.values())


def _find_copo_samples(profiles, sample_ids=None):
    profiles_by_id = {str(profile['_id']): profile for profile in profiles}
    query = {
        'profile_id': {'$in': list(profiles_by_id)},
        'deleted': helpers.get_not_deleted_flag(),
        BIOSAMPLE_ACCESSION: {'$exists': True, '$nin': ['', None]},
    }
    if sample_ids is not None:
        query['_id'] = {
            '$in': [ObjectId(str(i)) for i in sample_ids if ObjectId.is_valid(str(i))]
        }
    samples = Sample().get_collection_handle().find(query).sort('name', 1)
    return [
        _describe_copo_sample(sample, profiles_by_id[sample['profile_id']])
        for sample in samples
        if sample.get('profile_id') in profiles_by_id
    ]


def list_linkable_copo_samples(profile, user_id):
    '''COPO samples with a BioSample accession that a user can link to a batch.

    Returns `{'this_profile': [...], 'other_profiles': [...],
    'shared_profiles': [...]}` so that the profile's own samples can be listed
    first, then those of the user's other profiles and then those of profiles
    that other users have shared with them. Each sample has its ID, accession,
    name, taxon ID, scientific name and profile.
    '''
    profile_id = str(profile['_id'])
    profiles = get_accessible_profiles(user_id)
    if profile_id not in {str(p['_id']) for p in profiles}:
        profiles.append(profile)
    owned_profile_ids = {
        str(p['_id']) for p in profiles if str(p.get(PROFILE_USER_ID)) == str(user_id)
    }

    def by_profile_and_name(samples):
        return sorted(
            samples,
            key=lambda s: (s['profile_title'].lower(), s[LINKED_SAMPLE_NAME].lower()),
        )

    samples = _find_copo_samples(profiles)
    other_samples = [s for s in samples if s[LINKED_SOURCE_PROFILE_ID] != profile_id]
    return {
        'this_profile': [
            s for s in samples if s[LINKED_SOURCE_PROFILE_ID] == profile_id
        ],
        'other_profiles': by_profile_and_name(
            s for s in other_samples if s[LINKED_SOURCE_PROFILE_ID] in owned_profile_ids
        ),
        'shared_profiles': by_profile_and_name(
            s
            for s in other_samples
            if s[LINKED_SOURCE_PROFILE_ID] not in owned_profile_ids
        ),
    }


def get_linked_sample_sections(profile, linked_samples, user_id):
    '''The heading that each linked BioSample is listed under in a LIMS
    manifest, by accession. It depends on whose profile the sample is from.
    '''
    profile_id = str(profile['_id'])
    source_profile_ids = {
        sample[LINKED_SOURCE_PROFILE_ID]
        for sample in linked_samples
        if sample.get(LINKED_SOURCE_PROFILE_ID)
    } - {profile_id}
    owned_profile_ids = set()
    if source_profile_ids:
        owned_profile_ids = {
            str(source_profile['_id'])
            for source_profile in Profile()
            .get_collection_handle()
            .find(
                {'_id': {'$in': [ObjectId(i) for i in source_profile_ids]}},
                {PROFILE_USER_ID: 1},
            )
            if str(source_profile.get(PROFILE_USER_ID)) == str(user_id)
        }

    def get_section(source_profile_id):
        if not source_profile_id:
            return SECTION_ENA
        if source_profile_id == profile_id:
            return SECTION_THIS_PROFILE
        if source_profile_id in owned_profile_ids:
            return SECTION_OTHER_PROFILES
        return SECTION_SHARED_PROFILES

    return {
        sample[BIOSAMPLE_ACCESSION]: get_section(sample.get(LINKED_SOURCE_PROFILE_ID))
        for sample in linked_samples
    }


def _linked_sample(details, source):
    linked_sample = {
        BIOSAMPLE_ACCESSION: details[BIOSAMPLE_ACCESSION],
        LINKED_SAMPLE_NAME: details.get(LINKED_SAMPLE_NAME, ''),
        TAXON_ID: details.get(TAXON_ID, ''),
        SCIENTIFIC_NAME: details.get(SCIENTIFIC_NAME, ''),
        LINKED_SAMPLE_SOURCE: source,
        LINKED_DATE_LINKED: helpers.get_datetime(),
    }
    if source == LINKED_SOURCE_COPO:
        linked_sample[LINKED_SOURCE_SAMPLE_ID] = details[LINKED_SOURCE_SAMPLE_ID]
        linked_sample[LINKED_SOURCE_PROFILE_ID] = details[LINKED_SOURCE_PROFILE_ID]
    return linked_sample


def _get_existing_samples_batch(profile_id, batch_id):
    # Returns `(profile, batch, error)`
    from .edp_utils import _get_edp_profile

    profile = _get_edp_profile(profile_id)
    if not profile:
        return None, None, MESSAGES['not_edp_profile'].format(profile_title='')
    batch = find_batch(profile, batch_id)
    if not batch:
        return profile, None, MESSAGES['batch_not_found']
    if not is_existing_samples_batch(batch):
        return profile, batch, MESSAGES['not_existing_samples_batch']
    return profile, batch, ''


def _save_linked_samples(profile, batch_id, linked_samples):
    Profile().get_collection_handle().update_one(
        {'_id': profile['_id'], f'{PROFILE_SAMPLE_BATCHES}.{BATCH_ID}': batch_id},
        {
            '$set': {
                f'{PROFILE_SAMPLE_BATCHES}.$.{BATCH_LINKED_SAMPLES}': linked_samples
            }
        },
    )


def link_samples(profile_id, batch_id, user_id, sample_ids=(), accessions=()):
    '''Link BioSamples to a batch of existing samples.

    `sample_ids` are COPO samples that the user can access and `accessions`
    are looked up in ENA. Nothing is linked if any of them is invalid.
    BioSamples already linked to the batch are skipped. A batch cannot have
    more BioSamples than samples though one BioSample can be used by several
    of its LIMS samples.
    '''
    profile, batch, error = _get_existing_samples_batch(profile_id, batch_id)
    if error:
        return {'status': 'error', 'message': error}

    linked_samples = get_linked_samples(batch)
    linked_accessions = {s[BIOSAMPLE_ACCESSION] for s in linked_samples}
    errors = []
    skipped = []
    new_samples = []

    def add(details, source):
        accession = details[BIOSAMPLE_ACCESSION]
        if accession in linked_accessions:
            skipped.append(accession)
            return
        linked_accessions.add(accession)
        new_samples.append(_linked_sample(details, source))

    sample_ids = [str(sample_id) for sample_id in sample_ids or [] if sample_id]
    if sample_ids:
        profiles = get_accessible_profiles(user_id)
        if str(profile['_id']) not in {str(p['_id']) for p in profiles}:
            profiles.append(profile)
        copo_samples = _find_copo_samples(profiles, sample_ids)
        if len(copo_samples) != len(set(sample_ids)):
            errors.append(MESSAGES['copo_sample_not_available'])
        for sample in copo_samples:
            add(sample, LINKED_SOURCE_COPO)

    for accession in accessions or []:
        accession = clean_accession(accession)
        if not is_biosample_accession(accession):
            errors.append(
                MESSAGES['invalid_biosample_accession'].format(accession=accession)
            )
            continue
        if accession in linked_accessions:
            skipped.append(accession)
            continue
        try:
            add(lookup_biosample(accession), LINKED_SOURCE_ENA)
        except BiosampleNotFound:
            errors.append(MESSAGES['biosample_not_found'].format(accession=accession))
        except BiosampleLookupFailed as lookup_error:
            l.error(f'BioSample {accession} could not be looked up: {lookup_error}')
            errors.append(
                MESSAGES['biosample_lookup_failed'].format(accession=accession)
            )

    if errors:
        return {'status': 'error', 'message': '<br>'.join(errors)}

    no_of_samples = int(batch.get(PROFILE_NO_OF_SAMPLES) or 0)
    if len(linked_samples) + len(new_samples) > no_of_samples:
        return {
            'status': 'error',
            'message': MESSAGES['too_many_linked_samples'].format(
                no_of_samples=no_of_samples,
                linked_sample_count=len(linked_samples),
                samples_left_to_link=max(no_of_samples - len(linked_samples), 0),
            ),
        }

    if new_samples:
        _save_linked_samples(profile, batch_id, linked_samples + new_samples)

    message = ''
    status = 'success'
    if skipped:
        status = 'warning' if not new_samples else 'success'
        message = ' '.join(
            MESSAGES['biosample_already_linked'].format(accession=accession)
            for accession in skipped
        )
    return {'status': status, 'message': message, 'linked_count': len(new_samples)}


def unlink_samples(profile_id, batch_id, accessions):
    '''Unlink BioSamples from a batch until any of its samples have been
    submitted to the LIMS.'''
    from .edp_utils import get_submitted_batch_sample_counts

    profile, batch, error = _get_existing_samples_batch(profile_id, batch_id)
    if error:
        return {'status': 'error', 'message': error}
    if get_submitted_batch_sample_counts(profile).get(batch_id, 0):
        return {'status': 'error', 'message': MESSAGES['linked_samples_locked']}

    accessions = {clean_accession(accession) for accession in accessions or []}
    _save_linked_samples(
        profile,
        batch_id,
        [
            sample
            for sample in get_linked_samples(batch)
            if sample[BIOSAMPLE_ACCESSION] not in accessions
        ],
    )
    return {'status': 'success', 'message': ''}


def describe_linked_samples(linked_samples):
    # Linked samples as shown in the dialogue
    return [
        {
            BIOSAMPLE_ACCESSION: sample[BIOSAMPLE_ACCESSION],
            LINKED_SAMPLE_NAME: sample.get(LINKED_SAMPLE_NAME, ''),
            TAXON_ID: sample.get(TAXON_ID, ''),
            SCIENTIFIC_NAME: sample.get(SCIENTIFIC_NAME, ''),
            LINKED_SAMPLE_SOURCE: sample.get(LINKED_SAMPLE_SOURCE, ''),
        }
        for sample in linked_samples
    ]


def get_profile_linked_samples(profile):
    # The BioSamples linked to any of the profile's batches, once each
    linked_samples = {}
    for batch in get_sample_batches(profile):
        for sample in get_linked_samples(batch):
            linked_samples.setdefault(sample[BIOSAMPLE_ACCESSION], sample)
    return list(linked_samples.values())


def describe_existing_samples_batches(profile_id):
    '''The profile's batches of existing samples with their linked BioSamples,
    as shown in the dialogue that links them. Returns `None` if the profile
    isn't an EDP profile.'''
    from .edp_utils import (
        _get_edp_profile,
        describe_upload_batches,
        get_submitted_batch_sample_counts,
    )

    profile = _get_edp_profile(profile_id)
    if not profile:
        return None

    batches_by_id = {batch[BATCH_ID]: batch for batch in get_sample_batches(profile)}
    submitted_sample_counts = get_submitted_batch_sample_counts(profile)
    return [
        {
            BATCH_ID: described_batch[BATCH_ID],
            'name': described_batch['name'],
            PROFILE_NO_OF_SAMPLES: int(
                batches_by_id[described_batch[BATCH_ID]].get(PROFILE_NO_OF_SAMPLES) or 0
            ),
            'locked': bool(submitted_sample_counts.get(described_batch[BATCH_ID], 0)),
            BATCH_LINKED_SAMPLES: describe_linked_samples(
                get_linked_samples(batches_by_id[described_batch[BATCH_ID]])
            ),
        }
        for described_batch in describe_upload_batches(profile)
        if described_batch['is_existing_samples']
    ]
