'''Unit tests for looking up a registered sample (BioSample) at ENA.

To execute these tests, run: $ pytest test/unit/ena_utils/test_ena_samples.py
'''

from unittest import mock

import pytest

from common.repositories.ena import samples

SAMPLE_XML = '''<SAMPLE_SET>
  <SAMPLE accession="ERS0000001" alias="s1">
    <SAMPLE_NAME>
      <TAXON_ID>9606</TAXON_ID>
      <SCIENTIFIC_NAME>Homo sapiens</SCIENTIFIC_NAME>
    </SAMPLE_NAME>
  </SAMPLE>
</SAMPLE_SET>'''


def test_sample_xml_is_read():
    assert samples.parse_sample_xml(SAMPLE_XML) == samples.RegisteredSample(
        'ERS0000001', '9606', 'Homo sapiens'
    )


@pytest.mark.parametrize(
    'lookup, patched',
    [
        (
            lambda: samples.get_webin_sample('SAMEA1', 'Webin-1', 's3cret'),
            'ena_requests',
        ),
        (lambda: samples.get_public_sample('SAMEA1'), 'requests'),
    ],
)
def test_lookups_return_the_sample_or_none(lookup, patched):
    found = mock.Mock(status_code=200, text=SAMPLE_XML)
    missing = mock.Mock(status_code=404, text='')
    with mock.patch.object(samples, 'get_env', return_value='https://ena.example.org'):
        with mock.patch.object(getattr(samples, patched), 'get', return_value=found):
            assert lookup().taxon_id == '9606'
        with mock.patch.object(getattr(samples, patched), 'get', return_value=missing):
            assert lookup() is None


def test_webin_lookup_uses_the_given_login():
    with mock.patch.object(
        samples, 'get_env', return_value='https://ena.example.org/samples'
    ), mock.patch.object(
        samples.ena_requests, 'get', return_value=mock.Mock(status_code=404)
    ) as get:
        samples.get_webin_sample('SAMEA1', 'Webin-1', 's3cret')

    assert get.call_args.args == (
        'https://ena.example.org/samples/SAMEA1',
        'Webin-1',
        's3cret',
    )
