"""Unit tests for common.utils.helpers.

These cover the two pure functions in that module. Everything else in it calls
out to ENA, OLS or NCBI and belongs in a later batch with patched HTTP clients.

To execute these tests, run: $ pytest test/unit/validators/test_validator_helpers.py
"""

# Test suite for validator helper functions: validate_date, clean_str, and check_biocollection
# - validate_date: Tests date validation with various formats and past/future dates
# - clean_str: Tests string cleaning including whitespace removal
# - check_biocollection: Tests biocollection voucher registration checking with mocked HTTP responses

from datetime import date, timedelta
from unittest import mock

import pytest
import requests

from common.repositories.ena.biocollection import check_biocollection
from common.services.ols import (
    OntologyLookupUnavailable,
    check_ncbi_taxon_term,
    check_ontology_term,
)
from common.utils.helpers import (
    clean_str,
    validate_date,
)


def test_validate_date_accepts_a_past_date():
    yesterday = (date.today() - timedelta(days=1)).strftime('%Y-%m-%d')

    assert validate_date(yesterday) is None


@pytest.mark.parametrize(
    'bad_date',
    [
        '01-01-2020',  # right parts, wrong order
        '2020/01/01',  # right order, wrong separator
        '2020-13-01',  # month 13
        '2020-02-30',  # day does not exist in February
        'not-a-date',
        '',
    ],
)
def test_validate_date_rejects_malformed_dates(bad_date):
    with pytest.raises(ValueError, match='should be YYYY-MM-DD'):
        validate_date(bad_date)


@pytest.mark.parametrize(
    'offset_days',
    [
        0,  # today: the check is strictly-in-the-past, so today fails too
        1,  # tomorrow
        365,  # next year
    ],
)
def test_validate_date_rejects_today_and_future_dates(offset_days):
    # Computed relative to today rather than hardcoded, so the test stays
    # correct as time passes and does not need a clock-freezing library.
    future = (date.today() + timedelta(days=offset_days)).strftime('%Y-%m-%d')

    with pytest.raises(AssertionError, match='date is in the future'):
        validate_date(future)


@pytest.mark.parametrize(
    'raw, expected',
    [
        (' Homo sapiens ', 'Homo sapiens'),  # non-breaking spaces
        ('  padded  ', 'padded'),
        ('\tHomo sapiens\n', 'Homo sapiens'),
        ('Homo sapiens', 'Homo sapiens'),  # already clean
        (123, '123'),  # coerces non-strings
    ],
)
def test_clean_str_strips_surrounding_whitespace(raw, expected):
    assert clean_str(raw) == expected


@pytest.mark.xfail(
    strict=True,
    reason='clean_str() does not remove zero-width spaces. This is known, and this is an xfail test',
)
def test_clean_str_removes_zero_width_space():
    assert clean_str('Homo sapiens\u200b') == 'Homo sapiens'


def test_check_biocollection_rejects_unregistered_voucher():
    fake_response = mock.Mock(
        status_code=200,
        **{'json.return_value': {'success': False}},
    )

    with mock.patch(
        'common.repositories.ena.biocollection.requests.get', return_value=fake_response
    ):
        assert check_biocollection('V12345', 'type1') is False


def test_check_biocollection_accepts_registered_voucher():
    fake_response = mock.Mock(
        status_code=200,
        **{'json.return_value': {'success': True}},
    )

    with mock.patch(
        'common.repositories.ena.biocollection.requests.get', return_value=fake_response
    ):
        assert check_biocollection('V12345', 'type1') is True


def _ols_response(elements):
    return mock.Mock(status_code=200, **{'json.return_value': {'elements': elements}})


@pytest.mark.parametrize(
    'synonyms',
    [
        ['encephalon', 'brain'],  # plain strings
        [{'value': 'encephalon'}, {'value': 'brain'}],  # dicts with "value"
        ['encephalon', {'value': 'brain'}],  # mixed
    ],
)
def test_check_ontology_term_matches_synonym_in_either_format(synonyms):
    # OLS4 returns synonyms as plain strings or {"value": ...} dicts. A non-matching
    # string synonym used to fall through to .get() and raise AttributeError.
    element = {
        'label': ['something else'],
        'synonym': synonyms,
        'hierarchicalAncestor': ['http://purl.obolibrary.org/obo/UBERON_0000061'],
    }

    with mock.patch(
        'common.services.ols.requests.get', return_value=_ols_response([element])
    ):
        assert check_ontology_term('uberon', '0000061', 'brain') is True


def test_check_ontology_term_rejects_when_no_string_synonym_matches():
    element = {
        'label': ['something else'],
        'synonym': ['encephalon', 'cerebrum'],
        'hierarchicalAncestor': ['http://purl.obolibrary.org/obo/UBERON_0000061'],
    }

    with mock.patch(
        'common.services.ols.requests.get', return_value=_ols_response([element])
    ):
        assert check_ontology_term('uberon', '0000061', 'brain') is False


# An unreachable or failing OLS says nothing about the term itself so, it is
# raised rather than answered as an invalid term
@pytest.mark.parametrize(
    'ols_response',
    [
        requests.ConnectionError('connection refused'),
        requests.Timeout('read timed out'),
        mock.Mock(status_code=503),
        mock.Mock(status_code=429),
    ],
)
@pytest.mark.parametrize(
    'check',
    [
        lambda: check_ontology_term('uberon', '0000061', 'brain'),
        lambda: check_ncbi_taxon_term('9606'),
    ],
)
def test_ols_lookup_raises_when_ols_cannot_be_reached(check, ols_response):
    with mock.patch(
        'common.services.ols.requests.get', side_effect=[ols_response]
    ) as get:
        with pytest.raises(OntologyLookupUnavailable):
            check()
    assert get.call_args.kwargs['timeout']


def test_ncbi_taxon_that_ols_does_not_have_is_invalid():
    with mock.patch(
        'common.services.ols.requests.get',
        return_value=mock.Mock(status_code=404),
    ):
        assert check_ncbi_taxon_term('0') is False
