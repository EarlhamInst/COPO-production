import uuid

import numpy as np
from openpyxl.utils.cell import column_index_from_string
from pandas import Series

# Cell formats
CELL_FORMAT = {'num_format': '@', 'text_wrap': True, 'valign': 'top'}
DESC_EG_FORMAT = {'text_wrap': True, 'italic': True, 'font_color': '#808080'}
TITLE_FORMAT = {'bold': True}

SEPARATOR_FORMAT = {
    'bold': True,
    'align': 'left',
    'valign': 'vcenter',
    'bg_color': '#B5EAAA',
}

UNLOCKED_FORMAT = {'locked': False, **CELL_FORMAT}
LOCKED_ROW_FORMAT = {'bg_color': '#D3D3D3'}

COLUMN_WIDTH = 70
DATA_START_ROW = 5
MAX_ROW_INDEX = 1048575  # Last row of a worksheet (0-based)
DATA_RANGE = f'%s{DATA_START_ROW}:%s1048576'  # Range that data will be written to
DATA_VALIDATION_RANGE = "=%s!$%s$2:$%s$%s"
# Name of the worksheet for storing dropdown menu/enums/choices for fields
DATA_VALUES_WORKSHEET_NAME = 'data_values'
GUIDE_ROWS = 3  # description, example, separator
MAX_CHARACTER_LIMIT = 255
SEPARATOR_TEXT = 'FILL OUT INFORMATION BELOW THIS LINE'


def apply_field_dropdown_menu_options(
    writer,
    sheet_name,
    field_label,
    field_choice,
    column_letter,
    data_validation_column_index,
    data_validation_column_letter,
    addtl_data_validation=None,
):
    worksheet = writer.sheets[sheet_name]
    cell_start_end = DATA_RANGE % (column_letter, column_letter)

    if len(field_choice) > 0:
        source = ""
        number_of_char_for_choice = sum([len(str(x)) for x in field_choice])

        if number_of_char_for_choice <= MAX_CHARACTER_LIMIT:
            source = field_choice
        else:
            # Add `data_values` worksheet for storing the field choices
            s = Series(field_choice, name=field_label)
            s.to_frame().to_excel(
                writer,
                sheet_name=DATA_VALUES_WORKSHEET_NAME,
                index=False,
                header=True,
                startrow=0,
                startcol=data_validation_column_index,
            )
            column_length = max(
                s.astype(object).fillna('').astype(str).map(len).max(), len(field_label)
            )
            data_values_worksheet = writer.sheets[DATA_VALUES_WORKSHEET_NAME]
            data_values_worksheet.set_column(
                data_validation_column_index,
                data_validation_column_index,
                column_length,
            )
            source = DATA_VALIDATION_RANGE % (
                DATA_VALUES_WORKSHEET_NAME,
                data_validation_column_letter,
                data_validation_column_letter,
                str(len(field_choice) + 1),
            )
            data_validation_column_index = data_validation_column_index + 1

        worksheet.data_validation(
            cell_start_end,
            {
                'validate': 'list',
                'source': source,
                **(addtl_data_validation or {}),
            },
        )

    return data_validation_column_index


def protect_worksheet(writer, sheet_name, hide=False, allow_format=False):
    if sheet_name in writer.sheets:
        worksheet = writer.sheets[sheet_name]
        worksheet.protect(
            uuid.uuid4().hex,
            {'format_columns': allow_format, 'format_rows': allow_format},
        )

        if hide:
            worksheet.hide()


def apply_manifest_layout(
    writer, sheet_name, last_column_letter, editable_row_count=None
):
    # In a spreadsheet, Write and format row 4, format rows 2-3,
    # unlock the rows below row 4 then, protect the spreadsheet.
    # If `editable_row_count` is set e.g. by a profile type that limits a manifest
    # to the number of samples left to upload, only that number of rows from
    # row `DATA_START_ROW` can be filled in. The rows below them are greyed out
    # and stay locked so that no more rows can be added or filled in.
    worksheet = writer.sheets[sheet_name]
    cell_format = writer.book.add_format(SEPARATOR_FORMAT)
    worksheet.write('A4', SEPARATOR_TEXT, cell_format)
    cell_format = writer.book.add_format(SEPARATOR_FORMAT)
    worksheet.conditional_format(
        f'A4:{last_column_letter}4',
        {'type': 'no_errors', 'format': cell_format},
    )

    # Set the conditional format for locking rows 2 to 3
    cell_format = writer.book.add_format(DESC_EG_FORMAT)
    worksheet.conditional_format(
        f'A2:{last_column_letter}3',
        {'type': 'no_errors', 'format': cell_format},
    )

    # Set all rows below row 4 to unlocked (rows are 0-based here)
    first_data_row = DATA_START_ROW - 1
    last_data_row = (
        first_data_row + editable_row_count
        if editable_row_count is not None
        else first_data_row + 1000
    )
    cell_format = writer.book.add_format(UNLOCKED_FORMAT)
    for row in range(first_data_row, last_data_row):
        worksheet.set_row(row, None, cell_format)

    if editable_row_count is not None:
        # Grey out the rows that cannot be filled in by users
        worksheet.conditional_format(
            last_data_row,
            0,
            MAX_ROW_INDEX,
            column_index_from_string(last_column_letter) - 1,
            {
                'type': 'formula',
                'criteria': 'TRUE',
                'format': writer.book.add_format(LOCKED_ROW_FORMAT),
            },
        )

    # Protect the worksheet but allow users to resize columns and rows
    protect_worksheet(writer, sheet_name, allow_format=True)


def bold_mandatory_header(writer, sheet_name, column_letter):
    # Format row 1 for mandatory fields
    cell_format = writer.book.add_format(TITLE_FORMAT)
    writer.sheets[sheet_name].conditional_format(
        f'{column_letter}1',
        {'type': 'no_errors', 'format': cell_format},
    )


def remove_blank_rows(df):
    # Remove rows from dataframe that are completely blank
    # i.e. rows with empty values or equal to 0
    df = df.replace('', np.nan)
    df = df.dropna(how='all')
    df = df.astype(object).fillna('')
    return df


def remove_guide_rows(df):
    # Detect manifest layout where the first cell of
    # row 4 (data index 2) is equal to `SEPARATOR_TEXT`.
    # If present, the first three rows (related to description,
    # example, separator) will be dropped from the spreadsheet
    # without resetting the index
    if df.shape[0] >= GUIDE_ROWS and df.iloc[GUIDE_ROWS - 1, 0] == SEPARATOR_TEXT:
        return df.iloc[GUIDE_ROWS:, :]
    return df


def set_column_width(writer, sheet_name, df_transposed, field_label, field_description):
    column_index = df_transposed.columns.get_loc(field_label)
    column_length = max(len(field_label), min(len(field_description), COLUMN_WIDTH))
    cell_format = writer.book.add_format(CELL_FORMAT)

    writer.sheets[sheet_name].set_column(
        column_index, column_index, column_length, cell_format
    )


def transpose_df(df, fields):
    # Transpose the label, description and example columns
    # as well as an empty row for the manifest layout

    # Add missing column for fields not
    # present in the dataframe
    for field in fields:
        if field not in df.columns:
            df[field] = ''

    df_transposed = df.transpose().loc[fields]
    df_transposed.columns = df_transposed.iloc[0]
    return df_transposed
