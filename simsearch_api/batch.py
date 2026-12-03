"""Reading a submitted list of structures, then validating and deduplicating it."""

import csv
import io
from dataclasses import dataclass, field

from pydantic import BaseModel, ConfigDict

from simsearch_api.chemistry import InvalidSmiles, Prepared

JSON_TYPES = ("application/json",)
PLAIN_TYPES = ("text/plain",)
TABLE_TYPES = ("text/csv", "text/tsv")

SMILES_HEADER = "smiles"
ID_HEADERS = ("id", "query_id", "idnumber", "name")


class SubmissionError(Exception):
    """A body that cannot be read as a list of structures."""


class Entry(BaseModel):
    """One submitted structure and the id its submitter gave it."""

    model_config = ConfigDict(extra="forbid")

    id: str | None = None
    smiles: str


@dataclass
class Row:
    """One submitted structure and what became of it."""

    index: int
    smiles: str
    query_id: str | None = None
    prepared: Prepared | None = None
    error: str | None = None

    @property
    def ok(self):
        return self.prepared is not None


@dataclass
class Batch:
    """Submitted rows, and the distinct molecules they reduce to."""

    rows: list[Row] = field(default_factory=list)
    unique: list[Prepared] = field(default_factory=list)
    assignment: dict[int, int] = field(default_factory=dict)

    @property
    def representatives(self):
        """The first row to claim each unique molecule, by its position."""

        first = {}

        for index, position in self.assignment.items():
            first.setdefault(position, index)

        return first

    @property
    def counts(self):
        failed = sum(1 for row in self.rows if not row.ok)

        return {
            "submitted": len(self.rows),
            "unique": len(self.unique),
            "searched": len(self.rows) - failed,
            "failed": failed,
        }


def decode(raw):
    """A request body as text, tolerating the byte order mark Excel writes."""

    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise SubmissionError("the body is not UTF-8 text")


def looks_like_json(text):
    """A JSON batch body is always an object; `[` starts many SMILES instead."""

    return text.lstrip()[:1] == "{"


def parse_lines(text):
    """One structure per line, optionally followed by its id."""

    entries = []

    for line in text.splitlines():
        line = line.strip()

        if not line or line.startswith("#"):
            continue

        parts = line.split(None, 1)
        given = parts[1].strip() if len(parts) > 1 else ""

        entries.append(Entry(smiles=parts[0], id=given or None))

    return entries


def parse_table(text):
    """A delimited table whose header names a smiles column."""

    try:
        dialect = csv.Sniffer().sniff(text[:4096], delimiters=",\t;")
    except csv.Error:
        dialect = csv.excel

    reader = csv.DictReader(io.StringIO(text), dialect=dialect)
    headers = reader.fieldnames or []
    lookup = {(name or "").strip().lower(): name for name in headers}

    if SMILES_HEADER not in lookup:
        raise SubmissionError(
            f"no {SMILES_HEADER} column; the header names "
            f"{', '.join(headers) if headers else 'nothing'}")

    smiles_key = lookup[SMILES_HEADER]
    id_key = next((lookup[name] for name in ID_HEADERS if name in lookup), None)

    entries = []

    for record in reader:
        value = (record.get(smiles_key) or "").strip()

        if not value or value.startswith("#"):
            continue

        given = (record.get(id_key) or "").strip() if id_key else ""

        entries.append(Entry(smiles=value, id=given or None))

    return entries


def prepare(submitted, chemistry, blank_error="no SMILES supplied"):
    """Validate, clean and deduplicate a submitted list."""

    batch = Batch()
    seen = {}

    for index, item in enumerate(submitted):
        entry = item if isinstance(item, Entry) else Entry(smiles=item or "")
        text = entry.smiles.strip()
        row = Row(index=index, smiles=text, query_id=entry.id)
        batch.rows.append(row)

        if not text:
            row.error = blank_error
            continue

        try:
            row.prepared = chemistry.prepare(text)
        except InvalidSmiles as error:
            row.error = str(error)
            continue

        key = row.prepared.key
        position = seen.get(key)

        if position is None:
            position = len(batch.unique)
            seen[key] = position
            batch.unique.append(row.prepared)

        batch.assignment[index] = position

    return batch
