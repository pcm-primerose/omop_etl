"""
Check that all files of a trial have the same header, and write that header once per trial.

The trial dir `--trials-dir` should have one dir per trial, storign the individual .xlsx or .csv files.
Every file is read (using `n_rows` from row numbers or `first_row` (1-based)) of every sheet of an .xlsx file
or the csv file (split on predefined separator). Excel row nums count from first non-empty row.

The script prints (per trial) if the headers are the same, and if they are it copies them, if they differ it prints
why and doesn't copy any files (for that trial, trials are independent):
- fles of different formats (not compared).
- sheets missing from some files (sheets are matched by name except when every excel file for a trial just has one sheet.
- per sheet with more than one header (what files have which header, how they differ from most common heaers, col by col).
- if there is just one file for a trial, the headers are just copied as-is.

So only when every header for a trial is equal is the output header file created.
The exit code is 1 when any trial was not written.

Header cells are compared exactly, case and whitespace included (reports quote them, so a trailing space shows),
except that empty columns after the last named one are ignored: a sheet with stray data to the right of its header,
or a CSV line with extra trailing separators, has the same header as one without.

Usage:
    uv run python -m src.extract_primerose_headers.compare_trial_headers \
        --trials-dir src/extract_primerose_headers/trials \
        --output-dir src/extract_primerose_headers/output
"""

import argparse
import csv
import io
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from difflib import SequenceMatcher
from itertools import islice
from pathlib import Path

import polars as pl
import xlsxwriter


@dataclass(frozen=True)
class Trial:
    """
    The header is n_rows rows from row number first_row (1-based, as Excel and editors number rows).
    """

    first_row: int = 1  # rows above this are skipped
    n_rows: int = 1  # number of rows to inlcude from fist one (e.g. 3 takes top 3 rows)
    separator: str = ","  # csv files only


TRIALS = {
    "drup": Trial(),
    "finprove": Trial(n_rows=2, separator=";"),  # rows 1 and 2 together
    "impress": Trial(first_row=2),  # row 2 only; row 1 explains the variables
    "protarget": Trial(),
}
FORMATS = (".xlsx", ".csv")

# a csv file, or the one sheet of Excel files that each have one sheet: compared without a name, written as Sheet1.
UNNAMED_SHEET = ""
SKIPPED_PREFIXES = (".", "~$")

# one tuple per column, holding that column's cell in each header row ("" for an empty cell).
Header = tuple[tuple[str, ...], ...]


def header_columns(rows: Sequence[Sequence[str | None]]) -> Header:
    """
    Header rows as columns, without the empty columns after the last named one.
    """
    width = max((len(row) for row in rows), default=0)
    columns = [tuple((row[i] if i < len(row) else None) or "" for row in rows) for i in range(width)]
    while columns and not any(columns[-1]):
        columns.pop()
    return tuple(columns)


def read_excel_headers(path: Path, trial: Trial) -> dict[str, Header]:
    """
    Sheet name top header, for every sheet in workbook order.
    """
    sheets = pl.read_excel(
        path,
        sheet_id=0,
        has_header=False,
        infer_schema_length=0,
        drop_empty_rows=False,
        drop_empty_cols=False,
        raise_if_empty=False,
        read_options={"n_rows": trial.first_row - 1 + trial.n_rows},
    )
    return {name: header_columns(df.rows()[trial.first_row - 1 :]) for name, df in sheets.items()}


def read_csv_header(path: Path, trial: Trial) -> tuple[Header, bytes]:
    """
    The header, and the header lines as they are in the file.
    """
    with path.open("rb") as f:
        raw = b"".join(islice(f, trial.first_row - 1, trial.first_row - 1 + trial.n_rows))
    text = raw.decode("utf-8-sig", errors="backslashreplace")
    return header_columns(list(csv.reader(io.StringIO(text), delimiter=trial.separator))), raw


def write_excel_headers(path: Path, sheets: dict[str, Header]) -> None:
    workbook = xlsxwriter.Workbook(path)
    for name, header in sheets.items():
        worksheet = workbook.add_worksheet(name or None)  # None: excels default name, Sheet1
        for col, cells in enumerate(header):
            for row, cell in enumerate(cells):
                if cell:
                    worksheet.write_string(row, col, cell)
    workbook.close()


def column_label(i: int) -> str:
    """'5 (E)' for 0-based column index 4."""
    letters, n = "", i + 1
    while n:
        n, rest = divmod(n - 1, 26)
        letters = chr(ord("A") + rest) + letters
    return f"{i + 1} ({letters})"


def show(column: tuple[str, ...]) -> str:
    return " / ".join(map(repr, column))


def column_differences(reference: Header, header: Header) -> list[str]:
    """
    How header differs from reference: columns moved, renamed in place, extra or missing. Columns are numbered as in
    header, except missing ones, which are numbered as in reference.
    """
    # difflib aligns the two headers on their longest runs of equal columns, the rest is taken out of reference and put into header,
    # a column taken out in one place and put in at another has moved (paired in order, for duplicates)
    ops = [op for op in SequenceMatcher(None, reference, header, autojunk=False).get_opcodes() if op[0] != "equal"]
    taken_out, put_in = defaultdict(list), defaultdict(list)
    for _, i1, i2, j1, j2 in ops:
        for i in range(i1, i2):
            taken_out[reference[i]].append(i)
        for j in range(j1, j2):
            put_in[header[j]].append(j)
    moved = {j: i for column in taken_out.keys() & put_in.keys() for i, j in zip(taken_out[column], put_in[column])}
    moved_from = set(moved.values())

    lines = []
    for _, i1, i2, j1, j2 in ops:
        lines += [
            f"col {column_label(j)}: {show(header[j])} moved, is col {column_label(moved[j])} in the compared header" for j in range(j1, j2) if j in moved
        ]
        gone = [i for i in range(i1, i2) if i not in moved_from]
        new = [j for j in range(j1, j2) if j not in moved]
        if len(gone) == len(new):
            lines += [f"col {column_label(j)}: {show(reference[i])} -> {show(header[j])}" for i, j in zip(gone, new)]
        else:
            lines += [f"missing {show(reference[i])} (col {column_label(i)} in the compared header)" for i in gone]
            lines += [f"col {column_label(j)}: extra {show(header[j])}" for j in new]
    return lines


def header_differences(sheet: str, files_by_header: dict[Header, list[str]]) -> list[str]:
    """
    Each header compared with the one most files have, without a single most common one
    (two files that differ, or three that all differ), with the most common one whose first file name sorts first
    """
    variants = sorted(files_by_header.items(), key=lambda item: (-len(item[1]), item[1][0]))
    (reference, reference_files), *others = variants
    where = f"sheet {sheet!r} has" if sheet != UNNAMED_SHEET else "the files have"
    if len(others[0][1]) == len(reference_files):
        basis = f"no single most common one. Compared with the one in {', '.join(reference_files)}, picked by file name:"
    else:
        basis = f"compared with the most common one, in {', '.join(reference_files)}:"
    lines = [f"{where} {len(variants)} different headers, {basis}"]
    for header, files in others:
        same_columns = Counter(header) == Counter(reference)
        lines.append(f"  {', '.join(files)}:" + (" same columns, in a different order" if same_columns else ""))
        lines += [f"    {line}" for line in column_differences(reference, header)]
    return lines


def differences(headers: dict[str, dict[str, Header]]) -> list[str]:
    """
    Report lines for headers (file name to sheet name to header): missing sheets, then per-sheet header differences.
    """
    lines = []
    sheets = list(dict.fromkeys(sheet for file_sheets in headers.values() for sheet in file_sheets))
    for sheet in sheets:
        missing = [file for file, file_sheets in headers.items() if sheet not in file_sheets]
        if missing:
            lines.append(f"sheet {sheet!r} is missing from {len(missing)} of {len(headers)} files: {', '.join(missing)}")
    for sheet in sheets:
        files_by_header = defaultdict(list)
        for file, file_sheets in headers.items():
            if sheet in file_sheets:
                files_by_header[file_sheets[sheet]].append(file)
        if len(files_by_header) > 1:
            lines += header_differences(sheet, files_by_header)
    return lines


def process_trial(name: str, trial: Trial, trial_dir: Path, output_dir: Path) -> bool:
    """
    Print the header check of one trial, and write its header if all files agree, True when written
    """
    files = sorted(p for p in trial_dir.iterdir() if p.is_file() and not p.name.startswith(SKIPPED_PREFIXES))
    inputs = [p for p in files if p.suffix.lower() in FORMATS]
    formats = sorted({p.suffix.lower() for p in inputs})
    print(f"{name}: {len(inputs)} {'/'.join(formats)} files")
    if ignored := [p.name for p in files if p not in inputs]:
        print(f"  ignored, not .xlsx or .csv: {', '.join(ignored)}")

    csv_lines = {}
    if not inputs:
        problems = ["no .xlsx or .csv files"]
    elif len(formats) > 1:
        problems = [f"mixed formats, {fmt}: {', '.join(p.name for p in inputs if p.suffix.lower() == fmt)}" for fmt in formats]
    elif formats == [".csv"]:
        headers = {}
        for p in inputs:
            header, csv_lines[p.name] = read_csv_header(p, trial)
            headers[p.name] = {UNNAMED_SHEET: header}
        problems = differences(headers)
    else:
        headers = {p.name: read_excel_headers(p, trial) for p in inputs}
        if all(len(sheets) == 1 for sheets in headers.values()):
            files_by_sheet = defaultdict(list)
            for file, sheets in headers.items():
                files_by_sheet[next(iter(sheets))].append(file)
            if len(files_by_sheet) > 1:
                names = "; ".join(f"{sheet!r} in {', '.join(files)}" for sheet, files in files_by_sheet.items())
                print(f"  every file has one sheet, compared regardless of its name: {names}")
                headers = {file: {UNNAMED_SHEET: header for header in sheets.values()} for file, sheets in headers.items()}
        problems = differences(headers)

    for line in problems:
        print(f"  {line}")
    if problems:
        print("  not written")
        return False

    first = inputs[0].name
    output = output_dir / name / f"{name}_headers{formats[0]}"
    output.parent.mkdir(parents=True, exist_ok=True)
    if csv_lines:
        output.write_bytes(csv_lines[first])
    else:
        write_excel_headers(output, headers[first])
    if len(inputs) == 1:
        print(f"  one file, so nothing to compare: its header is copied to {output}")
    elif UNNAMED_SHEET in headers[first]:
        print(f"  all headers are equal, written to {output}")
    else:
        sheets = ", ".join(map(repr, headers[first]))
        print(f"  all files have the same sheets ({sheets}) and headers, written to {output}")
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check that the files of each trial share one header, and write it.")
    parser.add_argument("--trials-dir", "-i", type=Path, required=True, help="Folder with one folder per trial.")
    parser.add_argument("--output-dir", "-o", type=Path, required=True, help="Gets <trial>/<trial>_headers.<ext>.")
    args = parser.parse_args(argv)

    trial_dirs = {p.name: p for p in args.trials_dir.iterdir() if p.is_dir() and not p.name.startswith(".")}
    all_written = True
    for name in sorted(TRIALS.keys() | trial_dirs.keys()):
        if name not in TRIALS:
            print(f"{name}: skipped, no entry in TRIALS")
            all_written = False
        elif name not in trial_dirs:
            print(f"{name}: no folder in {args.trials_dir}")
            all_written = False
        else:
            all_written &= process_trial(name, TRIALS[name], trial_dirs[name], args.output_dir)
    return 0 if all_written else 1


if __name__ == "__main__":
    raise SystemExit(main())
