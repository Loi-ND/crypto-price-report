from openpyxl.worksheet import worksheet
from openpyxl.styles import Font, Alignment, PatternFill
from openpyxl.formatting.rule import CellIsRule

def adjust_columns(ws: worksheet, header_color: str, change_col: str | None = None) -> None:
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.alignment = Alignment(horizontal="center", vertical="center")
        cell.fill = PatternFill(start_color=header_color,
                                end_color=header_color,
                                fill_type="solid")
    for cell in ws[2]:
        cell.alignment = Alignment(horizontal="center")

    if change_col is not None:

        green_fill = PatternFill(start_color="C6EFCE",
                                 end_color="C6EFCE",
                                 fill_type="solid")

        red_fill = PatternFill(start_color="FFC7CE",
                               end_color="FFC7CE",
                               fill_type="solid")

        cell_range = f"{change_col}2:{change_col}2"

        ws.conditional_formatting.add(
            cell_range,
            CellIsRule(operator="greaterThan",
                       formula=["0"],
                       fill=green_fill)
        )

        ws.conditional_formatting.add(
            cell_range,
            CellIsRule(operator="lessThan",
                       formula=["0"],
                       fill=red_fill)
        )

    for column in ws.columns:
        max_length = 0
        col_letter = column[0].column_letter

        for cell in column:
            if cell.value:
                max_length = max(max_length, len(str(cell.value)))

        ws.column_dimensions[col_letter].width = max_length + 4