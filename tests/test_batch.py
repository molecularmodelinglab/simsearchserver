"""Submission parsing, receive-time preprocessing, deduplication and CSV rendering."""

import asyncio
import csv
import io
import json
import os
import sys

import numpy as np
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from rdkit.Chem import rdFingerprintGenerator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from simsearch_api import batch as batching
from simsearch_api.app import _as_csv
from simsearch_api.chemistry import FINGERPRINT_BITS, Chemistry


@pytest.fixture(scope="module")
def chemistry():
    """A Chemistry with everything `prepare` uses, and no model."""

    stub = Chemistry.__new__(Chemistry)
    stub.max_smiles_length = 150
    stub._generator = rdFingerprintGenerator.GetAtomPairGenerator(
        fpSize=FINGERPRINT_BITS, countSimulation=False)

    return stub


def test_stereoisomers_collapse_to_one_embedding(chemistry):
    result = batching.prepare(
        ["C[C@H](N)C(=O)O", "C[C@@H](N)C(=O)O", "CC(N)C(=O)O"], chemistry)

    assert result.counts == {"submitted": 3, "unique": 1, "searched": 3, "failed": 0}
    assert len(set(result.assignment.values())) == 1


def test_the_shown_form_keeps_stereo_and_the_dedup_key_drops_it(chemistry):
    prepared = chemistry.prepare("C[C@H](N)C(=O)O")

    assert "@" in prepared.canonical
    assert "@" not in prepared.key


def test_stereoisomers_are_shown_differently_though_they_dedup_together(chemistry):
    result = batching.prepare(["C[C@H](N)C(=O)O", "C[C@@H](N)C(=O)O"], chemistry)

    assert result.counts["unique"] == 1
    shown = {row.prepared.canonical for row in result.rows}
    assert len(shown) == 2


def test_distinct_molecules_stay_distinct(chemistry):
    result = batching.prepare(["CCO", "CCN", "CCC"], chemistry)

    assert result.counts["unique"] == 3


def test_the_same_molecule_written_two_ways_is_one(chemistry):
    result = batching.prepare(["CCO", "OCC"], chemistry)

    assert result.counts["unique"] == 1


def test_a_salt_is_reduced_to_its_largest_fragment(chemistry):
    result = batching.prepare(["CC(=O)[O-].[Na+]"], chemistry)
    row = result.rows[0]

    assert row.ok
    assert "largest fragment" in row.prepared.note
    assert "Na" not in row.prepared.canonical


def test_one_bad_row_does_not_sink_the_others(chemistry):
    result = batching.prepare(["CCO", "not-a-smiles", "CCN"], chemistry)

    assert [row.ok for row in result.rows] == [True, False, True]
    assert "could not parse" in result.rows[1].error
    assert result.counts == {"submitted": 3, "unique": 2, "searched": 2, "failed": 1}


def test_blank_rows_are_reported_not_dropped(chemistry):
    result = batching.prepare(["CCO", "", "   "], chemistry)

    assert len(result.rows) == 3
    assert result.counts["failed"] == 2
    assert [row.index for row in result.rows] == [0, 1, 2]


def test_an_over_length_smiles_fails_its_own_row(chemistry):
    result = batching.prepare(["C" * 200, "CCO"], chemistry)

    assert "151 characters" in result.rows[0].error or "200 characters" in result.rows[0].error
    assert result.rows[1].ok


def test_fingerprints_are_the_shipping_width(chemistry):
    result = batching.prepare(["c1ccccc1O"], chemistry)

    assert len(result.rows[0].prepared.fingerprint) == FINGERPRINT_BITS // 8


def test_a_line_may_carry_a_name_after_its_structure():
    entries = batching.parse_lines("CCO ethanol\nCCN\tethylamine\nCCC")

    assert [entry.smiles for entry in entries] == ["CCO", "CCN", "CCC"]
    assert [entry.id for entry in entries] == ["ethanol", "ethylamine", None]


def test_blank_and_comment_lines_are_skipped_not_failed():
    entries = batching.parse_lines("# my queries\n\nCCO\n   \nCCN\n")

    assert [entry.smiles for entry in entries] == ["CCO", "CCN"]


def test_a_table_finds_its_columns_whatever_their_order():
    entries = batching.parse_table("weight,SMILES,id\n46.07,CCO,CMPD-1\n")

    assert entries[0].smiles == "CCO"
    assert entries[0].id == "CMPD-1"


def test_a_tab_separated_table_is_read():
    entries = batching.parse_table("idnumber\tsmiles\nZ123\tCCO\n")

    assert entries[0].smiles == "CCO"
    assert entries[0].id == "Z123"


@pytest.mark.parametrize("header", batching.ID_HEADERS)
def test_an_id_is_found_under_any_of_its_names(header):
    entries = batching.parse_table(f"smiles,{header}\nCCO,X1\n")

    assert entries[0].id == "X1"


def test_a_table_without_a_smiles_column_names_what_it_found():
    with pytest.raises(batching.SubmissionError) as raised:
        batching.parse_table("structure,id\nCCO,X1\n")

    assert "structure" in str(raised.value)


def test_a_single_column_table_needs_no_delimiter():
    entries = batching.parse_table("smiles\nCCO\nCCN\n")

    assert [entry.smiles for entry in entries] == ["CCO", "CCN"]


def test_an_id_survives_preparation(chemistry):
    result = batching.prepare(
        [batching.Entry(id="CMPD-1", smiles="CCO"), "CCN"], chemistry)

    assert [row.query_id for row in result.rows] == ["CMPD-1", None]


class FakeLibrary:
    """Returns each query's own descriptor as its single hit."""

    name = "fake"
    num_neighbors = 2
    fingerprint_bytes = 64

    def __init__(self):
        self.batches = []

    def project(self, embeddings):
        return embeddings

    def describe(self):
        return {"name": self.name}

    async def search_batch(self, _client, descriptors, fingerprints, wanted, _timeout):
        self.batches.append(len(descriptors))

        return {"results": [
            {"hits": [{"identifier": f"HIT{int(d[0])}", "smiles": "CCO",
                       "distance": 0.0, "similarity": 1.0}] * wanted}
            for d in descriptors
        ]}


class FakeChemistry:
    """Embeds each SMILES as its position, so hits name their own query."""

    def __init__(self, real):
        self._real = real
        self.calls = []

    max_smiles_length = 150

    def prepare(self, smiles):
        return self._real.prepare(smiles)

    def embed_many(self, smiles):
        self.calls.append(list(smiles))

        return np.array([[float(i)] for i in range(len(smiles))], dtype=np.float32)


@pytest.fixture
def served(chemistry, monkeypatch):
    from simsearch_api import app as api

    library = FakeLibrary()
    fake = FakeChemistry(chemistry)

    monkeypatch.setattr(api.state, "config", {
        "limits": {"max_smiles_length": 150, "max_num_neighbors": 96,
                   "max_batch_size": 10, "batch_concurrency": 1,
                   "batch_timeout_seconds": 60.0, "max_body_bytes": 2048}})
    monkeypatch.setattr(api.state, "chemistry", fake)
    monkeypatch.setattr(api.state, "libraries", {"fake": library})
    monkeypatch.setattr(api.state, "client", None)
    monkeypatch.setattr(api.state, "batch_gate", asyncio.Semaphore(1))

    return {"api": api, "library": library, "chemistry": fake}


def run(coroutine):
    return asyncio.run(coroutine)


def test_duplicates_are_embedded_once_but_answered_twice(served):
    api = served["api"]

    answer = run(api._search_batch(api.BatchBody(
        smiles=["CCO", "OCC", "CCN"], library="fake")))

    assert served["chemistry"].calls == [["CCO", "CCN"]]
    assert served["library"].batches == [2]
    assert answer["counts"] == {"submitted": 3, "unique": 2, "searched": 3, "failed": 0}

    identifiers = [row["hits"][0]["identifier"] for row in answer["results"]]
    assert identifiers == ["HIT0", "HIT0", "HIT1"]


def test_failed_rows_keep_every_other_row_aligned(served):
    api = served["api"]

    answer = run(api._search_batch(api.BatchBody(
        smiles=["CCO", "not-a-smiles", "CCN", "", "CCC"], library="fake")))

    statuses = [row["status"] for row in answer["results"]]
    assert statuses == ["ok", "error", "ok", "error", "ok"]

    found = [row["hits"][0]["identifier"] for row in answer["results"] if row["status"] == "ok"]
    assert found == ["HIT0", "HIT1", "HIT2"]
    assert served["chemistry"].calls == [["CCO", "CCN", "CCC"]]


def test_a_note_survives_into_the_result(served):
    api = served["api"]

    answer = run(api._search_batch(api.BatchBody(
        smiles=["CC(=O)[O-].[Na+]"], library="fake")))

    assert "largest fragment" in answer["results"][0]["note"]


def test_over_the_batch_limit_is_refused(served):
    api = served["api"]

    with pytest.raises(HTTPException) as raised:
        run(api._search_batch(api.BatchBody(smiles=["CCO"] * 11, library="fake")))

    assert raised.value.status_code == 400


def test_an_empty_list_is_refused(served):
    api = served["api"]

    with pytest.raises(HTTPException) as raised:
        run(api._search_batch(api.BatchBody(smiles=[], library="fake")))

    assert raised.value.status_code == 400


def test_a_second_batch_is_turned_away_while_one_runs(served):
    api = served["api"]

    async def both():
        await api.state.batch_gate.acquire()
        try:
            return await api._search_batch(api.BatchBody(smiles=["CCO"], library="fake"))
        finally:
            api.state.batch_gate.release()

    with pytest.raises(HTTPException) as raised:
        run(both())

    assert raised.value.status_code == 429


def test_every_row_fails_without_calling_the_index(served):
    api = served["api"]

    answer = run(api._search_batch(api.BatchBody(
        smiles=["not-a-smiles", ""], library="fake")))

    assert answer["counts"]["searched"] == 0
    assert served["library"].batches == []


@pytest.fixture
def client(served):
    """The real route, with the model and the index faked out behind it."""

    return TestClient(served["api"].app)


BATCH = "/api/search/batch?library=fake"


def test_every_submission_shape_reaches_the_same_answer(client):
    bodies = [
        ("application/json", '{"smiles": ["CCO", "CCN"]}'),
        ("text/plain", "CCO\nCCN\n"),
        ("text/csv", "smiles\nCCO\nCCN\n"),
    ]

    answers = []

    for content_type, body in bodies:
        response = client.post(BATCH, content=body,
                              headers={"Content-Type": content_type})

        assert response.status_code == 200, response.text
        answers.append([row["canonical"] for row in response.json()["results"]])

    assert answers == [["CCO", "CCN"]] * 3


def test_a_json_body_is_read_even_when_the_header_is_wrong(client):
    response = client.post(BATCH, content='{"smiles": ["CCO"]}',
                           headers={"Content-Type": "application/x-www-form-urlencoded"})

    assert response.status_code == 200
    assert response.json()["counts"]["searched"] == 1


def test_a_plain_list_may_start_with_a_bracketed_atom(client):
    response = client.post(BATCH, content="[NH4+].[Cl-] salt\nCCO\n",
                           headers={"Content-Type": "text/plain"})

    assert response.status_code == 200, response.text
    assert [row.get("id") for row in response.json()["results"]] == ["salt", None]
    assert response.json()["counts"]["failed"] == 0


def test_a_headerless_table_starting_with_a_bracket_is_not_json(client):
    response = client.post(BATCH, content="[NH4+]\nCCO\n",
                           headers={"Content-Type": "text/csv"})

    assert response.status_code == 400
    assert "smiles column" in response.json()["detail"]


def test_an_undeclared_list_starting_with_a_bracket_says_what_is_accepted(client):
    response = client.post(BATCH, content="[NH4+]\nCCO\n",
                           headers={"Content-Type": "application/x-www-form-urlencoded"})

    assert response.status_code == 415
    assert "text/plain" in response.json()["detail"]


def test_a_declared_json_body_is_read_as_json(client):
    response = client.post(BATCH, content='  {"smiles": ["CCO"]}',
                           headers={"Content-Type": "application/json; charset=utf-8"})

    assert response.status_code == 200
    assert response.json()["counts"]["searched"] == 1


def test_an_unaccepted_content_type_says_what_is_accepted(client):
    response = client.post(BATCH, content="CCO",
                           headers={"Content-Type": "application/octet-stream"})

    assert response.status_code == 415
    assert "text/plain" in response.json()["detail"]


def test_an_empty_body_is_refused(client):
    response = client.post(BATCH, content="", headers={"Content-Type": "text/plain"})

    assert response.status_code == 400


def test_a_table_without_a_smiles_column_is_a_bad_request(client):
    response = client.post(BATCH, content="structure\nCCO\n",
                           headers={"Content-Type": "text/csv"})

    assert response.status_code == 400
    assert "structure" in response.json()["detail"]


def test_the_query_string_carries_options_a_text_body_cannot(client):
    response = client.post(f"{BATCH}&format=csv&n=3", content="CCO\n",
                           headers={"Content-Type": "text/plain"})

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")

    rows = list(csv.DictReader(io.StringIO(response.text)))
    assert len(rows) == 3


def test_the_query_string_wins_over_the_body(client):
    response = client.post(f"{BATCH}&n=3",
                           json={"smiles": ["CCO"], "num_neighbors": 1})

    assert response.status_code == 200
    assert len(response.json()["results"][0]["hits"]) == 3


def test_an_id_reaches_both_output_formats(client):
    submitted = {"smiles": [{"id": "CMPD-1", "smiles": "CCO"},
                            {"id": "CMPD-2", "smiles": "not-a-smiles"}]}

    answer = client.post(BATCH, json=submitted).json()

    assert [row["id"] for row in answer["results"]] == ["CMPD-1", "CMPD-2"]

    table = client.post(f"{BATCH}&format=csv", json=submitted).text
    rows = list(csv.DictReader(io.StringIO(table)))

    assert {row["query_id"] for row in rows} == {"CMPD-1", "CMPD-2"}
    assert rows[-1]["status"] == "error"


def test_a_table_saved_by_excel_is_read(client):
    """A byte order mark and CRLF endings are what a spreadsheet export sends."""

    body = "﻿smiles,id\r\nCCO,CMPD-1\r\n".encode("utf-8")
    answer = client.post(BATCH, content=body,
                         headers={"Content-Type": "text/csv"}).json()

    assert answer["counts"] == {"submitted": 1, "unique": 1, "searched": 1, "failed": 0}
    assert answer["results"][0]["id"] == "CMPD-1"


def test_windows_line_endings_do_not_reach_the_parser(client):
    answer = client.post(BATCH, content="CCO\r\nCCN\r\n",
                         headers={"Content-Type": "text/plain"}).json()

    assert [row["canonical"] for row in answer["results"]] == ["CCO", "CCN"]


def test_an_unknown_body_key_is_refused_by_name(client):
    response = client.post(BATCH, json={"smiles": ["CCO"], "neighbours": 4})

    assert response.status_code == 400
    assert "neighbours" in response.json()["detail"]


def test_validating_names_the_bad_rows_without_searching(client, served):
    answer = client.post(f"{BATCH}&validate_only=true",
                         content="CCO\nnot-a-smiles\nOCC\n",
                         headers={"Content-Type": "text/plain"}).json()

    assert answer["validate_only"] is True
    assert answer["counts"] == {"submitted": 3, "unique": 1, "searched": 2, "failed": 1}
    assert "could not parse" in answer["results"][1]["error"]

    assert served["chemistry"].calls == []
    assert served["library"].batches == []
    assert "hits" not in answer["results"][0]


def test_validating_reports_in_csv_too(client):
    table = client.post(f"{BATCH}&validate_only=true&format=csv",
                        content="CCO\nbad\n",
                        headers={"Content-Type": "text/plain"}).text
    rows = list(csv.DictReader(io.StringIO(table)))

    assert [row["status"] for row in rows] == ["ok", "error"]
    assert all(row["rank"] == "" for row in rows)


def test_validating_can_be_turned_off_from_the_query_string(client, served):
    answer = client.post(f"{BATCH}&validate_only=false",
                         json={"smiles": ["CCO"], "validate_only": True}).json()

    assert "validate_only" not in answer
    assert served["library"].batches == [1]


def test_a_duplicate_points_at_the_row_it_repeats(client):
    answer = client.post(BATCH, json={"smiles": ["CCO", "CCN", "OCC"]}).json()
    results = answer["results"]

    assert "duplicate_of" not in results[0]
    assert "duplicate_of" not in results[1]
    assert results[2]["duplicate_of"] == 0


def test_a_duplicate_is_marked_in_csv(client):
    table = client.post(f"{BATCH}&format=csv&n=1",
                        json={"smiles": ["CCO", "OCC"]}).text
    rows = list(csv.DictReader(io.StringIO(table)))

    assert [row["duplicate_of"] for row in rows] == ["", "0"]


def test_a_turned_away_batch_says_when_to_retry(client, served, monkeypatch):
    monkeypatch.setattr(served["api"].state, "batch_gate", asyncio.Semaphore(0))

    response = client.post(BATCH, json={"smiles": ["CCO"]})

    assert response.status_code == 429
    assert int(response.headers["Retry-After"]) > 0


def test_an_oversize_body_is_refused_before_it_is_parsed(client):
    response = client.post(BATCH, content="CCO\n" * 600,
                           headers={"Content-Type": "text/plain"})

    assert response.status_code == 413
    assert "2048" in response.json()["detail"]


def test_the_batch_contract_is_published(client, served):
    served["api"].state.chemistry.dim = 16
    published = client.get("/api/libraries").json()["batch"]

    assert "text/csv" in published["content_types"]
    assert published["smiles_column"] == "smiles"
    assert "validate_only" in published["options"]
    assert published["csv_columns"] == served["api"].CSV_COLUMNS


def test_the_documented_body_shapes_need_no_unresolved_reference(client):
    body = client.get("/openapi.json").json()
    content = body["paths"]["/api/search/batch"]["post"]["requestBody"]["content"]

    assert set(content) >= {"application/json", "text/plain", "text/csv"}
    assert "$ref" not in json.dumps(content["application/json"])


def test_csv_has_one_row_per_hit_and_one_per_failure():
    answer = {"results": [
        {"query": "CCO", "status": "ok", "canonical": "CCO", "hits": [
            {"identifier": "A1", "smiles": "CCO", "distance": 0.0, "similarity": 1.0},
            {"identifier": "A2", "smiles": "CCN", "distance": 0.5, "similarity": 0.4},
        ]},
        {"query": "bad", "status": "error", "error": "could not parse"},
    ]}

    rows = list(csv.DictReader(io.StringIO(_as_csv(answer))))

    assert len(rows) == 3
    assert [row["rank"] for row in rows] == ["1", "2", ""]
    assert rows[2]["error"] == "could not parse"
    assert rows[0]["identifier"] == "A1"
