'''Unit tests for the element that a schema's upload messages are shown in.

The server sends the ID of the element to the page. If the page has no element
with that ID, the message is not shown and nothing reports an error.

To execute these tests, run: $ pytest test/unit/schema_handlers/test_info_element.py
'''

import re
from pathlib import Path

from django.conf import settings

from common.schemas.schema_handlers.base import SchemaSpreadsheet
from src.apps import copo_schema_submission
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaSpreadsheet,
)

APP = Path(copo_schema_submission.__file__).parent
STATIC = Path(settings.BASE_DIR) / 'static/copo'
INFO_ID = SchemaSpreadsheet.info_html_id


def test_page_has_the_element_once():
    html = (APP / 'templates/copo/copo_schema.html').read_text()

    assert len(re.findall(rf'\bid="{INFO_ID}"', html)) == 1


def test_errors_are_exported_from_the_element():
    script = (APP / 'static/copo/js/copo_schema.js').read_text()

    assert f"doDL($('#{INFO_ID}').html())" in script


def test_element_is_cleared_when_the_dialog_is_closed():
    script = (STATIC / 'js/generic_handlers.js').read_text()

    assert f"$('#{INFO_ID}').empty().hide()" in script


def test_links_in_the_element_are_underlined():
    styles = (STATIC / 'css/style.css').read_text()

    assert f'#{INFO_ID} li a' in styles


def test_default_schema_class_uses_the_shared_element():
    assert DefaultSchemaSpreadsheet.info_html_id == INFO_ID
