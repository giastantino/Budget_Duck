"""Update the existing Tracking table through native Excel on Windows."""

from datetime import date

HEADERS = ("Date", "Type", "Category", "Amount", "Details", "Balance", "Effective Date")


def existing_rows_to_keep(rows, start_date, epoch, end_date=None):
    cutoff = (start_date - epoch).days
    end = (end_date - epoch).days if end_date else float("inf")
    kept = []
    for row in rows:
        if all(value is None for value in row):
            continue
        if row[1] == "Expenses":
            value = row[0]
            if isinstance(value, str):
                value = (date.fromisoformat(value[:10]) - epoch).days
            if not isinstance(value, (int, float)):
                raise ValueError("An existing expense in Tracking has no valid date")
            if cutoff <= value < end:
                continue
        kept.append(tuple(row))
    return kept


def excel_text(value):
    # Excel interprets some strings as formulas or numbers even when passed via COM.
    return "'" + value if isinstance(value, str) and value else value


def update_planner(path, records, start_date, end_date=None):
    import xlwings as xw

    with xw.App(visible=False, add_book=False) as app:
        app.display_alerts = False
        book = app.books.open(str(path), update_links=False)
        try:
            sheet = book.sheets["Budget Tracking"]
            table = sheet.tables["Tracking"].api
            if tuple(table.HeaderRowRange.Value2[0]) != HEADERS:
                raise ValueError(f"Unexpected Tracking table columns in {path.name}")
            epoch = date(1904, 1, 1) if book.api.Date1904 else date(1899, 12, 30)
            body = table.DataBodyRange
            original = body.Columns("A:E").Value2 if body is not None else ()
            rows = [
                ((record.date - epoch).days, "Expenses", record.category,
                 float(record.amount), record.description)
                for record in records
            ]
            rows.extend(existing_rows_to_keep(original, start_date, epoch, end_date))

            # ListRows.Add lets Excel extend calculated columns and table formatting.
            for _ in range(max(0, len(rows) - table.ListRows.Count)):
                table.ListRows.Add()
            body = table.DataBodyRange
            if body is not None:
                inputs = body.Columns("A:E")
                inputs.ClearContents()
                if rows:
                    target = sheet.range((body.Row, body.Column)).resize(len(rows), 5)
                    target.api.Value2 = tuple(
                        tuple(excel_text(value) for value in row) for row in rows
                    )
            app.calculate()
            book.save()
        finally:
            book.close()
