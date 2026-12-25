'''Unit tests for counting the records of each profile component shown
on the components' buttons of a profile

Each component that `setup_profile_types` creates with `show_count` must
have somewhere to count its records: a collection in `COMPONENT_COLLECTIONS`
or a function in `ProfileInfo.SPECIAL_COUNT_QUERIES`

To execute these tests, run: $ pytest test/unit/dal/test_profile_counts.py
'''

from types import SimpleNamespace
from unittest import mock

import pytest

from common.dal import profile_da
from common.dal.collections import handle_dict
from common.dal.profile_da import ProfileInfo, _count_data_files
from src.apps.copo_core.management.commands import setup_profile_types

NOT_DELETED = '0'


# -- Components created by `setup_profile_types` --


def created_components():
    created = []
    command = setup_profile_types.Command()
    command.stdout = mock.MagicMock()

    with mock.patch.multiple(
        setup_profile_types,
        AssociatedProfileType=mock.DEFAULT,
        Component=mock.DEFAULT,
        DataSchemas=mock.DEFAULT,
        ProfileType=mock.DEFAULT,
        RecordActionButton=mock.DEFAULT,
        TitleButton=mock.DEFAULT,
    ) as models:
        models['Component'].return_value.create_component.side_effect = (
            lambda **kwargs: created.append(kwargs) or mock.MagicMock()
        )
        command.handle()

    return [
        SimpleNamespace(
            name=kwargs['name'].lower(),
            schema_name=kwargs.get('schema_name', ''),
            show_count=kwargs.get('show_count', False),
        )
        for kwargs in created
    ]


COMPONENTS = created_components()


def test_setup_profile_types_creates_components():
    assert {'files', 'sample', 'read', 'reads_schema', 'rembi'} <= {
        c.name for c in COMPONENTS
    }


def test_accessions_and_profiles_are_not_counted():
    not_counted = {c.name for c in COMPONENTS if not c.show_count}
    assert {'accessions', 'accessions_schema', 'profile'} <= not_counted


@pytest.mark.parametrize(
    'component', [c for c in COMPONENTS if c.show_count], ids=lambda c: c.name
)
def test_every_counted_component_can_be_counted(component):
    query = ProfileInfo._count_query(component)
    if callable(query):
        return  # counted outside MongoDB e.g. data files in S3

    key, _, _ = query
    assert key in handle_dict, (
        f'{component.name} has no collection to count: add it to '
        'COMPONENT_COLLECTIONS or ProfileInfo.SPECIAL_COUNT_QUERIES '
        'in common/dal/profile_da.py'
    )


# -- `get_profiles_counts` --


def component(name, schema_name=''):
    return SimpleNamespace(name=name, schema_name=schema_name)


def profile(profile_id, profile_type):
    return {'_id': profile_id, 'type': profile_type}


@pytest.fixture
def collections():
    # Each collection returns no totals unless a test sets them
    collections = {
        key: mock.MagicMock(**{'aggregate.return_value': []})
        for key in ['sample', 'read', 'images', 'assembly']
    }
    with mock.patch.object(profile_da, 'handle_dict', collections):
        yield collections


@pytest.fixture
def components_of():
    # Sets the components with `show_count` of each profile type
    by_type = {}
    with mock.patch.object(profile_da, 'Component') as Component:
        Component.objects.filter.side_effect = (
            lambda profiletype__type__iexact, show_count: by_type.get(
                profiletype__type__iexact, []
            )
        )
        yield by_type


def match(profile_ids, **extra_filter):
    return {
        'profile_id': {'$in': profile_ids},
        'deleted': NOT_DELETED,
        **extra_filter,
    }


def test_records_are_counted_per_profile(collections, components_of):
    components_of['erga'] = [component('sample')]
    collections['sample'].aggregate.return_value = [{'_id': 'p1', 'count': 3}]

    counts = ProfileInfo.get_profiles_counts(
        [profile('p1', 'ERGA'), profile('p2', 'erga')]
    )

    assert counts == {'p1': {'sample': 3}, 'p2': {'sample': 0}}
    collections['sample'].aggregate.assert_called_once_with(
        [
            {'$match': match(['p1', 'p2'])},
            {'$group': {'_id': '$profile_id', 'count': {'$sum': 1}}},
        ]
    )


def test_one_query_is_made_per_component_of_each_profile_type(
    collections, components_of
):
    components_of['erga'] = [component('sample'), component('assembly')]
    components_of['genomics'] = [component('general_sample')]

    ProfileInfo.get_profiles_counts(
        [profile(f'p{i}', 'erga') for i in range(5)] + [profile('g1', 'genomics')]
    )

    # General samples are counted in the sample collection too
    assert collections['sample'].aggregate.call_count == 2
    assert collections['assembly'].aggregate.call_count == 1


def test_reads_on_sample_records_are_counted_not_the_samples(
    collections, components_of
):
    components_of['dtol'] = [component('read')]
    collections['read'].aggregate.return_value = [{'_id': 'p1', 'count': 7}]

    counts = ProfileInfo.get_profiles_counts([profile('p1', 'dtol')])

    assert counts == {'p1': {'read': 7}}
    collections['read'].aggregate.assert_called_once_with(
        [
            {'$match': match(['p1'], **{'read.0': {'$exists': True}})},
            {'$group': {'_id': '$profile_id', 'count': {'$sum': {'$size': '$read'}}}},
        ]
    )


def test_schema_components_sharing_a_collection_are_counted_by_schema(
    collections, components_of
):
    components_of['biodata'] = [
        component('rembi', 'COPO_IMAGE_REMBI'),
        component('stx_fish', 'COPO_IMAGE_STX_FISH'),
    ]

    ProfileInfo.get_profiles_counts([profile('p1', 'biodata')])

    matched = [
        call.args[0][0]['$match']
        for call in collections['images'].aggregate.call_args_list
    ]
    assert matched == [
        match(['p1'], schema_name='COPO_IMAGE_REMBI'),
        match(['p1'], schema_name='COPO_IMAGE_STX_FISH'),
    ]


def test_a_component_without_a_collection_is_not_counted(collections, components_of):
    components_of['erga'] = [component('not_a_component'), component('sample')]

    with mock.patch.object(profile_da, 'logger') as logger:
        counts = ProfileInfo.get_profiles_counts([profile('p1', 'erga')])

    assert counts == {'p1': {'sample': 0}}
    logger.error.assert_called_once()


def test_data_files_are_counted_with_their_own_function(collections, components_of):
    components_of['erga'] = [component('files')]
    count_files = mock.Mock(return_value={'p1': 4})

    with mock.patch.dict(ProfileInfo.SPECIAL_COUNT_QUERIES, {'files': count_files}):
        counts = ProfileInfo.get_profiles_counts(
            [profile('p1', 'erga'), profile('p2', 'erga')]
        )

    count_files.assert_called_once_with(['p1', 'p2'])
    assert counts == {'p1': {'files': 4}, 'p2': {'files': 0}}


def test_no_count_is_shown_if_it_cannot_be_made(collections, components_of):
    components_of['erga'] = [component('files')]

    with mock.patch.dict(
        ProfileInfo.SPECIAL_COUNT_QUERIES, {'files': mock.Mock(return_value=None)}
    ):
        counts = ProfileInfo.get_profiles_counts([profile('p1', 'erga')])

    assert counts == {}


def test_get_counts_counts_one_profile(collections, components_of):
    components_of['erga'] = [component('sample')]
    collections['sample'].aggregate.return_value = [{'_id': 'p1', 'count': 2}]

    with mock.patch.object(profile_da, 'Profile') as Profile:
        Profile.return_value.get_record.return_value = profile('p1', 'erga')
        assert ProfileInfo('p1').get_counts() == {'sample': 2}

        Profile.return_value.get_record.return_value = None
        assert ProfileInfo('missing').get_counts() == {}


# -- Data files in S3 --


@pytest.fixture
def s3():
    with mock.patch('common.s3.s3_connection.S3Connection') as S3Connection:
        s3 = S3Connection.return_value
        s3.s3_client.list_buckets.return_value = {
            'Buckets': [{'Name': 'p1'}, {'Name': 'p2'}]
        }
        yield s3


def test_data_files_are_counted_from_each_profiles_bucket(s3):
    s3.list_objects.side_effect = lambda bucket: {
        'p1': [{'Key': 'a.fastq.gz'}, {'Key': 'b.fastq.gz'}],
        'p2': [],
    }[bucket]

    # p3 has no bucket so nothing has been uploaded
    assert _count_data_files(['p1', 'p2', 'p3']) == {'p1': 2, 'p2': 0}
    s3.s3_client.list_buckets.assert_called_once()


def test_a_bucket_that_cannot_be_listed_is_not_counted(s3):
    s3.list_objects.return_value = False

    assert _count_data_files(['p1']) == {}


def test_data_files_are_not_counted_if_s3_cannot_be_reached(s3):
    s3.s3_client.list_buckets.side_effect = Exception('S3 is down')

    with mock.patch.object(profile_da, 'logger') as logger:
        assert _count_data_files(['p1']) is None
    logger.error.assert_called_once()
