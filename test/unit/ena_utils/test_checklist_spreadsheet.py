'''
To execute these tests, run: $ pytest test/unit/ena_utils/test_checklist_spreadsheet.py
'''

from unittest import mock

from common.repositories.ena import checklists, validators


class ExtraValidator:
    pass


def test_checklist_spreadsheet_uses_the_ena_validators():
    with (
        mock.patch.object(checklists, 'ThreadLocal'),
        mock.patch.object(checklists, 'Profile'),
        mock.patch.object(checklists, 'ProfileType'),
        mock.patch.object(checklists, 'EnaChecklist'),
    ):
        spreadsheet = checklists.EnaChecklistSpreadsheet(
            file=None,
            checklist_id='ERC000053',
            component='sample',
            validators=[ExtraValidator],
        )

    assert validators.TaxonValidator in spreadsheet.required_validators
    assert validators.MandatoryValuesValidator in spreadsheet.required_validators
    assert ExtraValidator in spreadsheet.required_validators
