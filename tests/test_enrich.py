from __future__ import annotations

import gzip
import hashlib
import json
import re
import subprocess
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path

import meds
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sumeds import (
    EnrichmentConfig,
    SummaryConfig,
    enrich_file,
    enrich_metadata,
    summarize,
)
from sumeds.cli import enrich_main
from sumeds.enrich import record_failure, short_error
from sumeds.io import MAP_DTYPE, scan_table, sink_table


def _names(value: dict[str, str] | list[dict[str, str]] | None) -> dict | None:
    """A names map as a dict: Polars 2 reads it as one, Polars 1 as map entries."""

    if value is None or isinstance(value, dict):
        return value
    return {entry["key"]: entry["value"] for entry in value}


@pytest.fixture
def athena_csv(tmp_path: Path) -> Path:
    directory = tmp_path / "athena"
    directory.mkdir()
    concepts = [
        (10, "Root", "Visit", "SNOMED", "ROOT", "S", None),
        (20, "Branch", "Visit", "SNOMED", "BRANCH", "S", None),
        (100, "Visit parent", "Visit", "SNOMED", "PARENT", "S", None),
        (200, "Versioned diagnosis", "Condition", "ICD10CM", "A01", "S", None),
        (300, "Urine pH", "Measurement", "LOINC", "5803-2", "S", None),
        (400, "Sibling", "Visit", "SNOMED", "SIB", "S", None),
        (500, "Child one", "Visit", "SNOMED", "CHILD1", "S", None),
        (600, "Child two", "Visit", "SNOMED", "CHILD2", "S", None),
        (700, "Child three", "Visit", "SNOMED", "CHILD3", "S", None),
        (800, "Child four", "Visit", "SNOMED", "CHILD4", "S", None),
        (900, "Invalid relative", "Visit", "SNOMED", "INVALID-RELATIVE", "S", "D"),
        (999, "Invalid concept", "Condition", "TEST", "BAD", None, "D"),
        (1100, "Cyclic relative", "Visit", "SNOMED", "CYCLE", "S", None),
        (
            5083,
            'Telehealth Provided Other than in Patient’s "Home',
            "Visit",
            "CMS Place of Service",
            "02",
            None,
            None,
        ),
        (
            9000,
            "Duplicate valid concept",
            "Visit",
            "CMS Place of Service",
            "02",
            None,
            None,
        ),
    ]
    pl.DataFrame(
        concepts,
        schema=[
            "concept_id",
            "concept_name",
            "domain_id",
            "vocabulary_id",
            "concept_code",
            "standard_concept",
            "invalid_reason",
        ],
        orient="row",
    ).write_csv(directory / "CONCEPT.csv", separator="\t", quote_style="never")
    hierarchy = [
        (10, 10, 0),
        (10, 20, 1),
        (10, 100, 2),
        (10, 5083, 3),
        (10, 200, 3),
        (10, 400, 3),
        (20, 100, 1),
        (20, 5083, 2),
        (20, 200, 2),
        (20, 400, 2),
        (100, 5083, 1),
        (100, 5083, 1),
        (100, 200, 1),
        (100, 400, 1),
        (100, 900, 1),
        (5083, 500, 1),
        (5083, 600, 2),
        (5083, 700, 3),
        (5083, 800, 4),
        (5083, 900, 1),
        (5083, 1100, 1),
        (5083, 12346, 1),
        (5083, 5083, 1),
        (500, 600, 1),
        (500, 700, 2),
        (500, 800, 3),
        (600, 700, 1),
        (600, 800, 2),
        (700, 800, 1),
        (900, 5083, 1),
        (1100, 5083, 1),
        (12345, 5083, 1),
    ]
    pl.DataFrame(
        hierarchy,
        schema=[
            "ancestor_concept_id",
            "descendant_concept_id",
            "min_levels_of_separation",
        ],
        orient="row",
    ).write_csv(directory / "CONCEPT_ANCESTOR.csv", separator="\t")
    return directory


def test_csv_enrichment_resolves_common_and_versioned_codes(
    athena_csv: Path,
) -> None:
    frame = pl.DataFrame(
        {
            "code": [
                "CMS Place of Service//02//end",
                "ICD10CM//2024//A01",
                "TEST//BAD//end",
                "malformed",
                "LAB//51491//units",
            ],
            "description": [None, "Keep this", None, None, "Existing lab name"],
            "parent_codes": [None, ["EXISTING"], None, None, ["LOINC/5803-2"]],
        },
        schema_overrides={"parent_codes": pl.List(pl.String)},
    ).lazy()

    rows = {
        row["code"]: row
        for row in enrich_metadata(frame, EnrichmentConfig(csv_dir=athena_csv))
        .collect()
        .to_dicts()
    }

    cms = rows["CMS Place of Service//02//end"]
    assert cms["concept_id"] == 5083
    assert cms["concept_code"] == "02"
    assert cms["description"].startswith("Telehealth")
    assert cms["parent_codes"] == [
        "SNOMED//BRANCH",
        "SNOMED//PARENT",
        "SNOMED//ROOT",
    ]
    versioned = rows["ICD10CM//2024//A01"]
    assert versioned["concept_id"] == 200
    assert versioned["concept_code"] == "A01"
    assert versioned["description"] == "Keep this"
    assert versioned["parent_codes"] == [
        "EXISTING",
        "SNOMED//BRANCH",
        "SNOMED//PARENT",
        "SNOMED//ROOT",
    ]
    assert rows["TEST//BAD//end"]["concept_id"] is None
    assert rows["malformed"]["concept_id"] is None
    lab = rows["LAB//51491//units"]
    assert lab["concept_id"] == 300
    assert lab["description"] == "Existing lab name"
    # Enrichment is non-destructive by default: the lookup reference stays verbatim.
    assert lab["parent_codes"] == ["LOINC/5803-2"]
    assert rows["malformed"]["parent_codes"] is None

    excluded = enrich_metadata(
        frame,
        EnrichmentConfig(csv_dir=athena_csv, exclude_self_parent_code=True),
    ).collect()
    assert (
        excluded.filter(pl.col("code") == "LAB//51491//units").to_dicts()[0][
            "parent_codes"
        ]
        is None
    )


def test_enrichment_never_removes_or_rewrites_existing_metadata(
    athena_csv: Path,
) -> None:
    existing = {
        "LAB//51491//units": ["LOINC/5803-2", "KEEP", "KEEP"],
        "ICD10CM//2024//A01": ["EXISTING", "SNOMED/BRANCH"],
        "not-in-athena": ["KEEP"],
    }
    frame = pl.DataFrame(
        {
            "code": list(existing),
            "description": ["Mine", None, "Also mine"],
            "parent_codes": list(existing.values()),
        }
    )
    rows = {
        row["code"]: row
        for row in enrich_metadata(frame.lazy(), EnrichmentConfig(csv_dir=athena_csv))
        .collect()
        .to_dicts()
    }
    for code, parents in existing.items():
        merged = rows[code]["parent_codes"]
        assert merged[: len(parents)] == parents
        added = merged[len(parents) :]
        spelled = {
            parent.replace("/", "//") for parent in parents if parent.count("/") == 1
        }
        assert not set(added) & (set(parents) | spelled)
        assert len(added) == len(set(added))
    assert rows["LAB//51491//units"]["description"] == "Mine"
    assert rows["not-in-athena"]["description"] == "Also mine"
    assert rows["ICD10CM//2024//A01"]["description"] is not None
    assert "SNOMED//BRANCH" not in rows["ICD10CM//2024//A01"]["parent_codes"]


def test_unmatched_relationship_arrays_pass_through(athena_csv: Path) -> None:
    frame = pl.DataFrame(
        {
            "code": ["not-in-athena"],
            "parent_codes": [[]],
            "child_codes": [[None]],
            "sibling_codes": [["KEEP"]],
        },
        schema_overrides={
            "parent_codes": pl.List(pl.String),
            "child_codes": pl.List(pl.String),
        },
    ).lazy()
    row = (
        enrich_metadata(
            frame,
            EnrichmentConfig(
                csv_dir=athena_csv,
                child_codes=True,
                sibling_codes=True,
            ),
        )
        .collect()
        .row(0, named=True)
    )

    assert row["parent_codes"] == []
    assert row["child_codes"] == [None]
    assert row["sibling_codes"] == ["KEEP"]


def test_csv_hierarchy_options_merge_depth_and_validate_codes(
    athena_csv: Path,
) -> None:
    frame = pl.DataFrame(
        {
            "code": ["CMS Place of Service//02//end"],
            "parent_codes": [["KEEP-PARENT", "SNOMED//ROOT"]],
            "child_codes": [["KEEP-CHILD", "SNOMED//CHILD1"]],
            "sibling_codes": [["KEEP-SIBLING"]],
        }
    ).lazy()
    row = (
        enrich_metadata(
            frame,
            EnrichmentConfig(
                csv_dir=athena_csv,
                child_codes=True,
                sibling_codes=True,
            ),
        )
        .collect()
        .row(0, named=True)
    )

    assert row["parent_codes"] == [
        "KEEP-PARENT",
        "SNOMED//ROOT",
        "SNOMED//BRANCH",
        "SNOMED//PARENT",
    ]
    assert row["child_codes"] == [
        "KEEP-CHILD",
        "SNOMED//CHILD1",
        "SNOMED//CHILD2",
        "SNOMED//CHILD3",
    ]
    assert row["sibling_codes"] == [
        "KEEP-SIBLING",
        "ICD10CM//A01",
        "SNOMED//BRANCH",
        "SNOMED//PARENT",
        "SNOMED//SIB",
    ]
    added = row["parent_codes"] + row["child_codes"] + row["sibling_codes"]
    assert not any(
        value in "|".join(added)
        for value in ("INVALID-RELATIVE", "CYCLE", "12345", "12346", "CHILD4")
    )


def test_csv_parent_toggle_and_custom_child_depth(athena_csv: Path) -> None:
    row = (
        enrich_metadata(
            pl.DataFrame(
                {
                    "code": ["CMS Place of Service//02//end"],
                    "parent_codes": [["KEEP"]],
                }
            ).lazy(),
            EnrichmentConfig(
                csv_dir=athena_csv,
                parent_codes=False,
                child_codes=True,
                child_depth=1,
            ),
        )
        .collect()
        .row(0, named=True)
    )

    assert row["parent_codes"] == ["KEEP"]
    assert row["child_codes"] == ["SNOMED//CHILD1"]
    assert "sibling_codes" not in row


def test_csv_root_has_no_parent(athena_csv: Path) -> None:
    row = (
        enrich_metadata(
            pl.DataFrame({"code": ["SNOMED//ROOT"]}).lazy(),
            EnrichmentConfig(csv_dir=athena_csv),
        )
        .collect()
        .row(0, named=True)
    )

    assert row["concept_id"] == 10
    assert row["parent_codes"] is None


def _write_vocabulary(
    directory: Path, layout: str, concept: pl.DataFrame, ancestor: pl.DataFrame
) -> None:
    """Write ``concept`` and ``ancestor`` in one of the vocabulary layouts."""

    def gzipped(frame: pl.DataFrame, path: Path, **options) -> None:
        with gzip.open(path, "wb") as file:
            file.write(frame.write_csv(**options).encode())

    tab = {"separator": "\t", "quote_style": "never"}
    directory.mkdir(parents=True)
    upper = concept.rename(str.upper)
    if layout == "athena_tab_csv":
        concept.write_csv(directory / "CONCEPT.csv", **tab)
        ancestor.write_csv(directory / "CONCEPT_ANCESTOR.csv", **tab)
    elif layout == "omop_comma_csv":
        concept.write_csv(directory / "concept.csv")
        ancestor.write_csv(directory / "concept_ancestor.csv")
    elif layout == "csv_gz":
        gzipped(upper, directory / "CONCEPT.csv.gz", **tab)
        gzipped(ancestor, directory / "concept_ancestor.csv.gz")
    elif layout == "csv_shards":
        (directory / "concept").mkdir()
        (directory / "concept" / "_SUCCESS").touch()
        concept.head(7).write_csv(directory / "concept" / "concept_0.csv")
        upper.slice(7).write_csv(directory / "concept" / "concept_1.csv", **tab)
        (directory / "concept_ancestor").mkdir()
        ancestor.write_csv(directory / "concept_ancestor" / "part-0.tsv", **tab)
    elif layout == "parquet_shards":
        # Shards with differing id types, and invalid_reason "" for a valid concept.
        (directory / "concept").mkdir()
        upper.head(7).with_columns(pl.col("CONCEPT_ID").cast(pl.Int32)).write_parquet(
            directory / "concept" / "concept_0.parquet"
        )
        upper.slice(7).with_columns(
            pl.col("CONCEPT_ID").cast(pl.String), pl.col("INVALID_REASON").fill_null("")
        ).write_parquet(directory / "concept" / "concept_1.parquet")
        (directory / "concept_ancestor").mkdir()
        ancestor.rename(str.upper).write_parquet(
            directory / "concept_ancestor" / "concept_ancestor_0.parquet"
        )
    else:
        upper.write_parquet(directory / "concept.parquet")
        ancestor.rename(str.upper).write_parquet(directory / "CONCEPT_ANCESTOR.parquet")


def _vocabulary_frames(athena_csv: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    def read(name: str) -> pl.DataFrame:
        return pl.read_csv(athena_csv / name, separator="\t", quote_char=None)

    # A comma in a name, which a comma-separated export must quote.
    concept = read("CONCEPT.csv").with_columns(
        pl.col("concept_name").replace("Branch", "Branch, general")
    )
    return concept, read("CONCEPT_ANCESTOR.csv")


def _enriched_by(directory: Path) -> pl.DataFrame:
    frame = pl.DataFrame(
        {
            "code": [
                "CMS Place of Service//02//end",
                "ICD10CM//2024//A01",
                "SNOMED//PARENT",
                "TEST//BAD//end",
            ]
        }
    ).lazy()
    config = EnrichmentConfig(csv_dir=directory, child_codes=True, sibling_codes=True)
    return enrich_metadata(frame, config).collect().sort("code")


@pytest.mark.parametrize(
    "layout",
    [
        "omop_comma_csv",
        "csv_gz",
        "csv_shards",
        "parquet_shards",
        "single_parquet",
    ],
)
def test_vocabulary_layouts_match_athena_csv(
    athena_csv: Path, tmp_path: Path, layout: str
) -> None:
    """Every vocabulary layout enriches exactly as Athena's tab-separated CSV."""

    concept, ancestor = _vocabulary_frames(athena_csv)
    _write_vocabulary(tmp_path / "tab", "athena_tab_csv", concept, ancestor)
    _write_vocabulary(tmp_path / layout, layout, concept, ancestor)

    expected = _enriched_by(tmp_path / "tab")
    assert _names(expected["parent_names"][0])["SNOMED//BRANCH"] == "Branch, general"
    assert expected["child_codes"].list.len().sum() > 0
    assert expected["sibling_codes"].list.len().sum() > 0
    assert _enriched_by(tmp_path / layout).equals(expected)


def test_vocabulary_candidates_and_mixed_shards(
    athena_csv: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    concept, ancestor = _vocabulary_frames(athena_csv)
    directory = tmp_path / "vocabulary"
    _write_vocabulary(directory, "single_parquet", concept, ancestor)
    # Parquet comes before CSV and a file before a folder; the others are ignored.
    (directory / "CONCEPT.csv").write_text("unreadable\n")
    (directory / "concept").mkdir()
    (directory / "concept" / "concept_0.parquet").write_text("unreadable")
    with caplog.at_level("INFO", logger="sumeds.enrich"):
        enriched = _enriched_by(directory)
    assert enriched.filter(pl.col("code") == "SNOMED//PARENT")["concept_id"][0] == 100
    assert (
        "vocabulary table CONCEPT: reading concept.parquet, ignoring CONCEPT.csv, "
        "concept/ (1 shard)" in caplog.text
    )
    assert "vocabulary table CONCEPT_ANCESTOR: reading CONCEPT_ANCESTOR.parquet" in (
        caplog.text
    )

    (directory / "concept.parquet").unlink()
    (directory / "CONCEPT.csv").unlink()
    (directory / "concept" / "concept_1.csv").write_text("concept_id\n1\n")
    with pytest.raises(ValueError, match="mixes Parquet and CSV shards"):
        _enriched_by(directory)


def test_postgres_uses_batched_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        assert command[:2] == ["psql", "postgresql://example/omop"]
        assert "COPY requested FROM STDIN" in kwargs["input"]
        assert "CMS Place of Service,02" in kwargs["input"]
        assert "ca.min_levels_of_separation > 0" in kwargs["input"]
        assert "NOT EXISTS" in kwargs["input"]
        assert "related.invalid_reason IS NULL" in kwargs["input"]
        assert "h.min_levels_of_separation <= 2" in kwargs["input"]
        assert "child_h.min_levels_of_separation = 1" in kwargs["input"]
        assert "'sibling'::text" in kwargs["input"]
        assert "related.concept_name AS _related_concept_name" in kwargs["input"]
        stdout = (
            "_target_code,_rank,description,vocabulary_id,concept_id,concept_code,"
            "domain_id,standard_concept,_relationship,_related_vocabulary_id,"
            "_related_concept_code,_related_concept_name\n"
            "CMS Place of Service//02//end,0,Telehealth,CMS Place of Service,5083,02,"
            "Visit,,parent,SNOMED,PARENT,Parent concept\n"
            "CMS Place of Service//02//end,0,Telehealth,CMS Place of Service,5083,02,"
            "Visit,,parent,SNOMED,PARENT,Parent concept\n"
            "CMS Place of Service//02//end,0,Telehealth,CMS Place of Service,5083,02,"
            "Visit,,child,SNOMED,CHILD1,Child concept\n"
            "CMS Place of Service//02//end,0,Telehealth,CMS Place of Service,5083,02,"
            "Visit,,sibling,SNOMED,SIB,\n"
        )
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr("sumeds.enrich.subprocess.run", fake_run)
    result = enrich_metadata(
        pl.DataFrame({"code": ["CMS Place of Service//02//end"]}).lazy(),
        EnrichmentConfig(
            postgres="postgresql://example/omop",
            child_codes=True,
            sibling_codes=True,
            child_depth=2,
        ),
    ).collect()

    assert result["concept_id"].to_list() == [5083]
    assert result["concept_code"].to_list() == ["02"]
    assert result["parent_codes"].to_list() == [["SNOMED//PARENT"]]
    assert result["child_codes"].to_list() == [["SNOMED//CHILD1"]]
    assert result["sibling_codes"].to_list() == [["SNOMED//SIB"]]
    assert _names(result["parent_names"][0]) == {"SNOMED//PARENT": "Parent concept"}
    assert _names(result["child_names"][0]) == {"SNOMED//CHILD1": "Child concept"}
    # A related code without a name is left out of the names map.
    assert _names(result["sibling_names"][0]) == {}


def test_postgres_parent_toggle_preserves_unmatched_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        assert "'parent'::text" not in kwargs["input"]
        assert "'child'::text" not in kwargs["input"]
        assert "'sibling'::text" not in kwargs["input"]
        stdout = (
            "_target_code,_rank,description,vocabulary_id,concept_id,concept_code,"
            "domain_id,standard_concept,_relationship,_related_vocabulary_id,"
            "_related_concept_code,_related_concept_name\n"
            "SNOMED//ROOT,0,Root,SNOMED,10,ROOT,Visit,S,,,,\n"
        )
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr("sumeds.enrich.subprocess.run", fake_run)
    rows = (
        enrich_metadata(
            pl.DataFrame(
                {
                    "code": ["SNOMED//ROOT", "not-in-athena"],
                    "parent_codes": [["KEEP"], []],
                }
            ).lazy(),
            EnrichmentConfig(
                postgres="postgresql://example/omop",
                parent_codes=False,
            ),
        )
        .collect()
        .to_dicts()
    )

    assert rows[0]["concept_id"] == 10
    assert rows[0]["parent_codes"] == ["KEEP"]
    assert rows[1]["concept_id"] is None
    assert rows[1]["parent_codes"] == []


def test_postgres_rejects_copy_terminators(monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected_run(*args, **kwargs):
        pytest.fail("psql must not run for newline-containing candidates")

    monkeypatch.setattr("sumeds.enrich.subprocess.run", unexpected_run)
    with pytest.raises(ValueError, match="newlines"):
        enrich_metadata(
            pl.DataFrame({"code": ["VOCAB//code\n\\.\nSELECT 1;"]}).lazy(),
            EnrichmentConfig(postgres="postgresql://example/omop"),
        )


def test_standalone_handles_csv_and_null_columns(
    athena_csv: Path, tmp_path: Path
) -> None:
    csv_input = tmp_path / "codes.csv"
    csv_output = tmp_path / "enriched.csv"
    parquet_output = tmp_path / "enriched.parquet"
    csv_input.write_text(
        "code,description,parent_codes,concept_id\n"
        "CMS Place of Service//02//end,,,\n"
        "LAB//51491//units,Existing lab name,LOINC/5803-2,\n"
    )
    enrich_file(csv_input, csv_output, EnrichmentConfig(csv_dir=athena_csv))
    csv_rows = {row["code"]: row for row in pl.read_csv(csv_output).to_dicts()}
    cms = csv_rows["CMS Place of Service//02//end"]
    assert cms["concept_id"] == 5083
    assert cms["parent_codes"] == "SNOMED//BRANCH|SNOMED//PARENT|SNOMED//ROOT"
    lab = csv_rows["LAB//51491//units"]
    assert lab["concept_id"] == 300
    assert lab["parent_codes"] == "LOINC/5803-2"

    enrich_file(csv_input, parquet_output, EnrichmentConfig(csv_dir=athena_csv))
    assert pl.read_parquet(parquet_output).schema["concept_id"] == pl.Int64

    json_input = tmp_path / "codes.json"
    json_output = tmp_path / "enriched.json"
    json_input.write_text(
        '[{"code":"CMS Place of Service//02//end",'
        '"description":null,"parent_codes":null}]'
    )
    enrich_file(json_input, json_output, EnrichmentConfig(csv_dir=athena_csv))
    json_row = pl.read_json(json_output).row(0, named=True)
    assert json_row["concept_id"] == 5083
    assert json_row["parent_codes"] == [
        "SNOMED//BRANCH",
        "SNOMED//PARENT",
        "SNOMED//ROOT",
    ]


def test_names_are_a_map_in_every_output_format(
    athena_csv: Path, tmp_path: Path
) -> None:
    source = tmp_path / "codes.parquet"
    pl.DataFrame({"code": ["CMS Place of Service//02//end"]}).write_parquet(source)
    config = EnrichmentConfig(csv_dir=athena_csv)
    expected = {
        "SNOMED//BRANCH": "Branch",
        "SNOMED//PARENT": "Visit parent",
        "SNOMED//ROOT": "Root",
    }

    parquet = enrich_file(source, tmp_path / "out.parquet", config)
    table = pq.read_table(parquet)
    assert table.schema.field("parent_names").type == pa.map_(pa.string(), pa.string())
    assert dict(table.column("parent_names")[0].as_py()) == expected
    # Polars reads the map back (as pl.Map on Polars 2), and so does enrichment.
    assert _names(pl.read_parquet(parquet)["parent_names"][0]) == expected
    again = enrich_file(parquet, tmp_path / "again.parquet", config)
    assert dict(pq.read_table(again).column("parent_names")[0].as_py()) == expected

    csv = enrich_file(source, tmp_path / "out.csv", config)
    assert json.loads(pl.read_csv(csv)["parent_names"][0]) == expected
    # JSON stores map entries on every Polars version.
    entries = [{"key": key, "value": name} for key, name in expected.items()]
    json_output = enrich_file(source, tmp_path / "out.json", config)
    assert pl.read_json(json_output)["parent_names"].to_list() == [entries]
    ndjson = enrich_file(source, tmp_path / "out.ndjson", config)
    assert pl.read_ndjson(ndjson)["parent_names"].to_list() == [entries]


@pytest.mark.parametrize("suffix", [".parquet", ".csv", ".json", ".ndjson"])
def test_names_maps_round_trip_through_every_format(
    suffix: str, tmp_path: Path
) -> None:
    """Every row has different keys, more rows than JSON schema inference reads."""

    names = [{f"V//{index}": f"name {index}"} for index in range(150)] + [{}, None]
    frame = pl.DataFrame(
        {
            "code": [str(index) for index in range(len(names))],
            "parent_names": [
                None
                if value is None
                else [{"key": k, "value": v} for k, v in value.items()]
                for value in names
            ],
        },
        schema={"code": pl.String, "parent_names": MAP_DTYPE},
    )
    path = tmp_path / f"names{suffix}"
    sink_table(frame.lazy(), path)
    back = scan_table(path).collect()["parent_names"].to_list()
    if suffix == ".csv":
        back = [None if value is None else json.loads(value) for value in back]
    assert [_names(value) for value in back] == names


def test_aligned_names_lists_of_earlier_versions_are_read(
    athena_csv: Path, tmp_path: Path
) -> None:
    """Earlier versions wrote a names list aligned with its codes list."""

    frame = pl.DataFrame(
        {
            "code": ["LOCAL"],
            "parent_codes": [["LOCAL//PARENT", "SNOMED/BRANCH"]],
            "parent_names": [["Local parent", None]],
        }
    )
    config = EnrichmentConfig(csv_dir=athena_csv)
    expected = {
        "LOCAL//PARENT": "Local parent",
        "SNOMED/BRANCH": "Branch",
        "SNOMED//ROOT": "Root",
    }
    row = enrich_metadata(frame.lazy(), config).collect().row(0, named=True)
    assert _names(row["parent_names"]) == expected

    # In CSV, as a JSON array.
    source = tmp_path / "old.csv"
    source.write_text(
        "code,parent_codes,parent_names\n"
        'LOCAL,LOCAL//PARENT|SNOMED/BRANCH,"[""Local parent"", null]"\n'
    )
    output = enrich_file(source, tmp_path / "new.csv", config)
    assert json.loads(pl.read_csv(output)["parent_names"][0]) == expected


def test_parquet_outputs_have_meds_types(meds_dataset: Path, tmp_path: Path) -> None:
    """Polars writes ``large_string``; MEDS-valid input must stay MEDS-valid."""

    source = meds_dataset / "metadata" / "codes.parquet"
    meds.CodeMetadataSchema.validate(pq.read_table(source))
    rules = {
        "schema": "sumeds-rules/0.1",
        "hierarchy": [
            {
                "id": "path",
                "pattern": r"^(?P<path>.+)$",
                "group": "path",
                "mode": "separator",
                "separator": "//",
            }
        ],
    }
    enriched = enrich_file(
        source, tmp_path / "enriched.parquet", EnrichmentConfig(rules=rules)
    )
    table = pq.read_table(enriched)
    meds.CodeMetadataSchema.validate(table)
    assert table.num_rows == pq.read_metadata(source).num_rows

    summary = summarize(
        meds_dataset, tmp_path / "summary.parquet", SummaryConfig(min_subjects=1)
    )
    schema = pq.read_schema(summary)
    assert schema.field("code").type == pa.string()
    assert schema.field("parent_codes").type == pa.list_(pa.string())


def test_standalone_cli(athena_csv: Path, tmp_path: Path, capsys) -> None:
    input_path = tmp_path / "codes.parquet"
    output_path = tmp_path / "enriched.parquet"
    pl.DataFrame({"code": ["CMS Place of Service//02//end"]}).write_parquet(input_path)

    assert (
        enrich_main(
            [
                str(input_path),
                "-o",
                str(output_path),
                "--athena-csv",
                str(athena_csv),
                "--no-parent-codes",
                "--child-codes",
                "--sibling-codes",
                "--child-depth",
                "1",
            ]
        )
        == 0
    )
    captured = capsys.readouterr()
    assert f"Wrote {output_path}" in captured.out
    assert "Enrichment report" in captured.out
    assert "Athena matches added:      1 rows, 1 unique codes" in captured.out
    assert "Descriptions" in captured.out
    assert "Parent-code lists" in captured.out
    assert "4/4" in captured.err
    result = pl.read_parquet(output_path)
    assert result["concept_id"].to_list() == [5083]
    assert "parent_codes" not in result
    assert result["child_codes"].to_list() == [["SNOMED//CHILD1"]]
    assert result["sibling_codes"].to_list() == [
        [
            "ICD10CM//A01",
            "SNOMED//BRANCH",
            "SNOMED//PARENT",
            "SNOMED//SIB",
        ]
    ]


def test_summary_enriches_only_released_rows(
    meds_dataset: Path, athena_csv: Path, tmp_path: Path
) -> None:
    replacement = "CMS Place of Service//02//end"
    paths = [
        *sorted((meds_dataset / "data").glob("*.parquet")),
        meds_dataset / "metadata" / "codes.parquet",
    ]
    for path in paths:
        table = pq.read_table(path)
        values = [
            replacement if value.as_py() == "A" else value.as_py()
            for value in table["code"]
        ]
        index = table.schema.get_field_index("code")
        pq.write_table(
            table.set_column(index, table.schema.field(index), pa.array(values)), path
        )

    output = summarize(
        meds_dataset,
        tmp_path / "summary.parquet",
        SummaryConfig(
            min_subjects=3,
            rare_code_label="ICD10CM//2024//A01",
            enrichment=EnrichmentConfig(csv_dir=athena_csv),
        ),
    )
    rows = {row["code"]: row for row in pl.read_parquet(output).to_dicts()}

    assert rows[replacement]["concept_id"] == 5083
    assert rows[replacement]["description"] == "Common code"
    masked = rows["ICD10CM//2024//A01"]
    assert masked["is_masked"] is True
    assert masked["concept_id"] is None


def test_enrichment_config_is_strict(tmp_path: Path) -> None:
    path = tmp_path / "summary.yaml"
    path.write_text(
        "enrichment:\n"
        "  csv_dir: athena\n"
        "  parent_codes: false\n"
        "  child_codes: true\n"
        "  sibling_codes: true\n"
        "  exclude_self_parent_code: false\n"
        "  child_depth: 2\n"
    )
    assert SummaryConfig.from_yaml(path).enrichment == EnrichmentConfig(
        csv_dir=tmp_path / "athena",
        parent_codes=False,
        child_codes=True,
        sibling_codes=True,
        exclude_self_parent_code=False,
        child_depth=2,
    )

    path.write_text("enrichment:\n  csv_dir: athena\n  postgres: dbname=omop\n")
    with pytest.raises(ValueError, match="exactly one"):
        SummaryConfig.from_yaml(path)
    path.write_text("enrichment:\n  csv_directory: athena\n")
    with pytest.raises(ValueError, match="Unknown configuration"):
        SummaryConfig.from_yaml(path)
    path.write_text("enrichment:\n  csv_dir: athena\n  child_depth: 0\n")
    with pytest.raises(ValueError, match="child_depth"):
        SummaryConfig.from_yaml(path)
    with pytest.raises(ValueError, match="parent_codes"):
        EnrichmentConfig(csv_dir=tmp_path, parent_codes="yes")  # type: ignore[arg-type]


def test_self_parent_exclusion_skips_leading_null(athena_csv: Path) -> None:
    frame = pl.LazyFrame(
        {"code": ["LOCAL"], "parent_codes": [[None, "SNOMED/PARENT", "KEEP"]]}
    )
    row = (
        enrich_metadata(
            frame,
            EnrichmentConfig(csv_dir=athena_csv, exclude_self_parent_code=True),
        )
        .collect()
        .row(0, named=True)
    )

    assert row["concept_id"] == 100
    assert row["parent_codes"] == ["KEEP", "SNOMED//BRANCH", "SNOMED//ROOT"]


def test_parent_order_does_not_decide_the_match(athena_csv: Path) -> None:
    """MEDS-Extract's union leaves the parent order to chance; the match must not follow it.

    Both references are valid. The first by vocabulary and code wins, as with packs.
    """
    parents = ["SNOMED/PARENT", "KEEP", "LOINC/5803-2"]
    for order in (parents, parents[::-1]):
        frame = pl.LazyFrame({"code": ["LOCAL"], "parent_codes": [order]})
        row = (
            enrich_metadata(frame, EnrichmentConfig(csv_dir=athena_csv))
            .collect()
            .row(0, named=True)
        )
        assert (row["vocabulary_id"], row["concept_code"]) == ("LOINC", "5803-2")
        assert row["parent_codes"][:3] == order  # existing parents stay verbatim

        excluded = (
            enrich_metadata(
                frame,
                EnrichmentConfig(csv_dir=athena_csv, exclude_self_parent_code=True),
            )
            .collect()
            .row(0, named=True)
        )
        # The matched reference is dropped wherever it is; the others keep their order.
        assert excluded["parent_codes"][:2] == [p for p in order if p != "LOINC/5803-2"]


def test_standalone_enriches_in_place(athena_csv: Path, tmp_path: Path, capsys) -> None:
    source = tmp_path / "codes.parquet"
    pl.DataFrame(
        {
            "code": ["LAB//51491//units", "CMS Place of Service//02//end"],
            "parent_codes": [["LOINC/5803-2"], None],
        }
    ).write_parquet(source)
    copy = tmp_path / "enriched.parquet"
    enrich_file(source, copy, EnrichmentConfig(csv_dir=athena_csv))

    enrich_file(source, source, EnrichmentConfig(csv_dir=athena_csv), verbose=True)

    assert pl.read_parquet(source).equals(pl.read_parquet(copy))
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".")] == []
    # The coverage report compares the input as it was, before the replace.
    report = capsys.readouterr().out
    assert "Athena matches added:      2 rows, 2 unique codes" in report


_RECORD_KEYS = [
    "enriched",
    "status",
    "sumeds_version",
    "rules",
    "rules_sha256",
    "ontology_source",
    "athena",
    "options",
    "sources",
    "enriched_at",
    "coverage",
]
_DEFAULT_OPTIONS = {
    "parent_codes": True,
    "child_codes": False,
    "sibling_codes": False,
    "child_depth": 3,
    "exclude_self_parent_code": False,
    "packs": True,
    "loinc_hierarchy": False,
}


def test_enriching_a_meds_root_in_place_records_it_in_dataset_json(
    meds_dataset: Path, athena_csv: Path
) -> None:
    metadata = meds_dataset / "metadata"
    codes = metadata / "codes.parquet"
    dataset_json = metadata / "dataset.json"
    pl.DataFrame(
        {"code": ["LAB//51491//units", "CMS Place of Service//02//end", "OTHER"]}
    ).with_columns(
        description=pl.lit(None, pl.String),
        parent_codes=pl.Series([["LOINC/5803-2"], None, None]),
    ).write_parquet(codes)
    original = json.loads(dataset_json.read_text())
    config = EnrichmentConfig(csv_dir=athena_csv)

    enrich_file(codes, codes, config)

    written = json.loads(dataset_json.read_text())
    meds.DatasetMetadataSchema.validate(written)
    # Every other key is kept, in order, and the record is added last.
    assert list(written) == [*original, "sumeds_enrichment"]
    assert {key: written[key] for key in original} == original
    record = written["sumeds_enrichment"]
    assert list(record) == _RECORD_KEYS
    assert record["enriched"] is True and record["status"] == "complete"
    assert record["sources"] == {"athena": {"status": "applied"}}
    assert record["sumeds_version"] == version("sumeds")
    assert record["rules"] is None and record["rules_sha256"] is None
    assert record["ontology_source"] is None
    # An Athena download is recorded as used, never by its location.
    assert record["athena"] is True
    assert str(athena_csv) not in dataset_json.read_text()
    assert record["options"] == _DEFAULT_OPTIONS
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", record["enriched_at"])
    assert record["coverage"] == {
        "codes": 3,
        "described": [0, 2],
        "with_parent_codes": [1, 2],
    }
    assert [p.name for p in metadata.iterdir() if p.name.startswith(".")] == []

    # Enriching again adds nothing, so neither file is rewritten.
    before = codes.read_bytes(), dataset_json.read_bytes()
    enrich_file(codes, codes, config)
    assert (codes.read_bytes(), dataset_json.read_bytes()) == before

    # With other options, the record is replaced: same place, the new coverage.
    enrich_file(codes, codes, replace(config, child_codes=True))
    again = json.loads(dataset_json.read_text())
    assert list(again) == list(written)
    assert again["sumeds_enrichment"]["coverage"] == {
        "codes": 3,
        "described": [2, 2],
        "with_parent_codes": [2, 2],
    }


def test_the_record_replaces_an_earlier_one_and_keeps_the_layout(
    meds_dataset: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SUMEDS_ONTOLOGY_SOURCE", raising=False)
    dataset_json = meds_dataset / "metadata" / "dataset.json"
    original = {
        "dataset_name": "synthetic",
        "sumeds_enrichment": {"enriched": True, "stale": True},
        "code_modifier_columns": ["modifier"],
        "custom_etl_key": {"kept": [1, 2]},
    }
    dataset_json.write_text(json.dumps(original, indent=4) + "\n")
    rules = tmp_path / "my_rules.yaml"
    rules.write_text(
        "schema: sumeds-rules/0.1\n"
        "hierarchy:\n"
        "  - {id: path, pattern: '^(?P<path>.+)$', group: path, separator: '//'}\n"
    )
    codes = meds_dataset / "metadata" / "codes.parquet"
    enrich_file(codes, codes, EnrichmentConfig(rules=rules, packs=True))

    text = dataset_json.read_text()
    written = json.loads(text)
    assert list(written) == list(original)
    assert written["custom_etl_key"] == {"kept": [1, 2]}
    record = written["sumeds_enrichment"]
    assert "stale" not in record
    assert record["rules"] == "my_rules.yaml"
    assert record["rules_sha256"] == hashlib.sha256(rules.read_bytes()).hexdigest()
    assert record["ontology_source"] == "rvandewater/sumeds-ontologies@v0.2.0"
    assert record["athena"] is False
    # An indented file stays indented, with its final newline.
    assert text.startswith('{\n  "dataset_name"') and text.endswith("}\n")


def test_no_record_without_a_meds_dataset_json(
    meds_dataset: Path, athena_csv: Path, tmp_path: Path
) -> None:
    config = EnrichmentConfig(csv_dir=athena_csv)
    # A loose codes.parquet has no dataset.json to record in, and none is created.
    loose = tmp_path / "loose" / "codes.parquet"
    loose.parent.mkdir()
    pl.read_parquet(meds_dataset / "metadata" / "codes.parquet").write_parquet(loose)
    enrich_file(loose, loose, config)
    assert sorted(p.name for p in loose.parent.iterdir()) == ["codes.parquet"]

    # Enriching a MEDS root's codes into another file leaves its dataset.json alone.
    dataset_json = meds_dataset / "metadata" / "dataset.json"
    before = dataset_json.read_bytes()
    enrich_file(
        meds_dataset / "metadata" / "codes.parquet", tmp_path / "out.parquet", config
    )
    assert dataset_json.read_bytes() == before

    # A failure is recorded only for a MEDS dataset's codes, never for a loose file.
    assert not record_failure(loose, {}, OSError("x"), "retry")

    # An invalid dataset.json is left as it is, with a warning; the codes are enriched.
    dataset_json.write_text('{"dataset_name": 5}')
    codes = meds_dataset / "metadata" / "codes.parquet"
    with pytest.warns(UserWarning, match="not recording the enrichment"):
        enrich_file(codes, codes, config)
    assert dataset_json.read_text() == '{"dataset_name": 5}'
    assert "concept_id" in pl.read_parquet_schema(codes)


def test_short_errors_hold_no_table_values() -> None:
    assert (
        short_error(ValueError("bad rule\n  at line 2"))
        == "ValueError: bad rule at line 2"
    )
    assert (
        short_error(
            FileNotFoundError("Athena file not found: /data/athena/v5/CONCEPT.csv"),
            redact={"/data/athena": "<A>", "/data/athena/v5": "<ATHENA_DIR>"},
        )
        == "FileNotFoundError: Athena file not found: <ATHENA_DIR>/CONCEPT.csv"
    )
    # Only whole paths are replaced, and URLs lose their credentials, query and fragment.
    assert short_error(
        OSError("/data/athena2 and /data/athena."), redact={"/data/athena": "<A>"}
    ) == ("OSError: /data/athena2 and <A>.")
    assert short_error(
        OSError("could not download https://u:t@h.org/p/x.json?s=1: down")
    ) == ("OSError: could not download https://h.org/p/x.json: down")
    # Polars and Arrow messages can quote values, so only their type is kept.
    try:
        pl.DataFrame({"x": ["patient-text"]}).select(pl.col("x").cast(pl.Int64))
    except pl.exceptions.PolarsError as error:
        assert short_error(error) == type(error).__name__
    assert short_error(pa.lib.ArrowInvalid("value 'patient-text'")) == "ArrowInvalid"
    assert short_error(RuntimeError("psql: value 'x'")) == "RuntimeError"
    assert len(short_error(ValueError("x" * 1000))) == 300


def _athena_icd(directory: Path) -> Path:
    directory.mkdir()
    concepts = [
        (1, "Heart failure", "Condition", "ICD10CM", "I50", None, None),
        (2, "Systolic heart failure", "Condition", "ICD10CM", "I50.2", None, None),
        (3, "Acute on chronic", "Condition", "ICD10CM", "I50.23", None, None),
        (4, "Retired header", "Condition", "ICD10CM", "I50.9", None, "D"),
        (5, "Spinal devices", "Procedure", "ICD9Proc", "84.8", None, None),
        (6, "Other musculoskeletal", "Procedure", "ICD9Proc", "84", None, None),
        (7, "Pedicle-based", "Procedure", "ICD9Proc", "84.82", None, None),
    ]
    pl.DataFrame(
        concepts,
        schema=[
            "concept_id",
            "concept_name",
            "domain_id",
            "vocabulary_id",
            "concept_code",
            "standard_concept",
            "invalid_reason",
        ],
        orient="row",
    ).write_csv(directory / "CONCEPT.csv", separator="\t")
    pl.DataFrame(
        schema={
            "ancestor_concept_id": pl.Int64,
            "descendant_concept_id": pl.Int64,
            "min_levels_of_separation": pl.Int64,
        }
    ).write_csv(directory / "CONCEPT_ANCESTOR.csv", separator="\t")
    return directory


def test_athena_icd_parents_are_the_valid_shorter_codes(tmp_path: Path) -> None:
    athena = _athena_icd(tmp_path / "athena")
    frame = pl.DataFrame(
        {"code": ["ICD10CM//I50.23", "ICD9Proc//84.82", "ICD10CM//I50"]}
    )
    rows = {
        row["code"]: row
        for row in enrich_metadata(frame.lazy(), EnrichmentConfig(csv_dir=athena))
        .collect()
        .to_dicts()
    }
    assert rows["ICD10CM//I50.23"]["parent_codes"] == ["ICD10CM//I50", "ICD10CM//I50.2"]
    assert _names(rows["ICD10CM//I50.23"]["parent_names"]) == {
        "ICD10CM//I50": "Heart failure",
        "ICD10CM//I50.2": "Systolic heart failure",
    }
    assert rows["ICD9Proc//84.82"]["parent_codes"] == ["ICD9Proc//84", "ICD9Proc//84.8"]
    assert rows["ICD10CM//I50"]["parent_codes"] is None
    off = enrich_metadata(
        frame.lazy(), EnrichmentConfig(csv_dir=athena, parent_codes=False)
    ).collect()
    assert "parent_codes" not in off.columns


def test_postgres_icd_parents_are_looked_up_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = []

    def fake_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        calls.append(kwargs["input"])
        header = (
            "_target_code,_rank,description,vocabulary_id,concept_id,concept_code,"
            "domain_id,standard_concept,_relationship,_related_vocabulary_id,"
            "_related_concept_code,_related_concept_name\n"
        )
        if len(calls) == 1:
            body = "ICD10CM//I50.23,0,Acute,ICD10CM,3,I50.23,Condition,,,,,\n"
        else:
            assert "ICD10CM//I50.2,ICD10CM,I50.2,0" in kwargs["input"]
            assert "'parent'::text" not in kwargs["input"]
            body = (
                "ICD10CM//I50.2,0,Systolic,ICD10CM,2,I50.2,Condition,,,,,\n"
                "ICD10CM//I50,0,Heart failure,ICD10CM,1,I50,Condition,,,,,\n"
            )
        return subprocess.CompletedProcess(command, 0, header + body, "")

    monkeypatch.setattr("sumeds.enrich.subprocess.run", fake_run)
    result = enrich_metadata(
        pl.DataFrame({"code": ["ICD10CM//I50.23"]}).lazy(),
        EnrichmentConfig(postgres="postgresql://example/omop"),
    ).collect()
    assert len(calls) == 2
    assert result["parent_codes"].to_list() == [["ICD10CM//I50", "ICD10CM//I50.2"]]
    assert _names(result["parent_names"][0]) == {
        "ICD10CM//I50": "Heart failure",
        "ICD10CM//I50.2": "Systolic",
    }


def test_single_slash_codes_are_their_own_concept(
    athena_csv: Path, tmp_path: Path
) -> None:
    frame = pl.DataFrame(
        {
            "code": ["SNOMED/PARENT", "SNOMED/UNKNOWN"],
            "parent_codes": [["SNOMED/BRANCH"], ["SNOMED/BRANCH"]],
        }
    )
    rows = {
        row["code"]: row
        for row in enrich_metadata(frame.lazy(), EnrichmentConfig(csv_dir=athena_csv))
        .collect()
        .to_dicts()
    }
    # OMOP-style VOCABULARY/CODE is a layout: the code is its own concept, not
    # its first parent.
    known = rows["SNOMED/PARENT"]
    assert known["concept_id"] == 100 and known["description"] == "Visit parent"
    assert known["parent_codes"] == ["SNOMED/BRANCH", "SNOMED//ROOT"]
    assert _names(known["parent_names"]) == {
        "SNOMED/BRANCH": "Branch",
        "SNOMED//ROOT": "Root",
    }
    # A code missing from Athena is not taken for its parent of the same
    # vocabulary; the parent is still named and its ancestors are added.
    unknown = rows["SNOMED/UNKNOWN"]
    assert unknown["concept_id"] is None and unknown["description"] is None
    assert unknown["parent_codes"] == ["SNOMED/BRANCH", "SNOMED//ROOT"]
    assert _names(unknown["parent_names"]) == {
        "SNOMED/BRANCH": "Branch",
        "SNOMED//ROOT": "Root",
    }

    # The same code written with its dots still identifies the code.
    athena = _athena_icd(tmp_path / "icd")
    row = (
        enrich_metadata(
            pl.LazyFrame(
                {"code": ["ICD10CM//I5023"], "parent_codes": [["ICD10CM/I50.23"]]}
            ),
            EnrichmentConfig(csv_dir=athena),
        )
        .collect()
        .row(0, named=True)
    )
    assert row["concept_id"] == 3 and row["concept_code"] == "I50.23"


def test_every_parent_reference_is_named_and_expanded(tmp_path: Path) -> None:
    athena = _athena_icd(tmp_path / "athena")
    frame = pl.LazyFrame(
        {
            "code": ["DIAGNOSIS//chf"],
            "parent_codes": [["ICD10CM/I50.23", "ICD9Proc/84.82", "LOCAL"]],
        }
    )
    row = (
        enrich_metadata(frame, EnrichmentConfig(csv_dir=athena))
        .collect()
        .row(0, named=True)
    )
    # The first reference identifies the code; the second is a parent whose
    # ancestors are ancestors of the code as well.
    assert row["concept_id"] == 3
    assert row["parent_codes"] == [
        "ICD10CM/I50.23",
        "ICD9Proc/84.82",
        "LOCAL",
        "ICD10CM//I50",
        "ICD10CM//I50.2",
        "ICD9Proc//84",
        "ICD9Proc//84.8",
    ]
    # Each entry is named as the list spells it; LOCAL has no name.
    assert _names(row["parent_names"]) == {
        "ICD10CM/I50.23": "Acute on chronic",
        "ICD9Proc/84.82": "Pedicle-based",
        "ICD10CM//I50": "Heart failure",
        "ICD10CM//I50.2": "Systolic heart failure",
        "ICD9Proc//84": "Other musculoskeletal",
        "ICD9Proc//84.8": "Spinal devices",
    }
    excluded = (
        enrich_metadata(
            frame, EnrichmentConfig(csv_dir=athena, exclude_self_parent_code=True)
        )
        .collect()
        .row(0, named=True)
    )
    # The reference used to match the code is removed and never added back.
    assert excluded["parent_codes"] == [
        "ICD9Proc/84.82",
        "LOCAL",
        "ICD10CM//I50",
        "ICD10CM//I50.2",
        "ICD9Proc//84",
        "ICD9Proc//84.8",
    ]


def test_postgres_looks_up_references_in_the_same_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = []

    def fake_run(command: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
        calls.append(kwargs["input"])
        assert "\tSNOMED//BRANCH,SNOMED,BRANCH,0" in kwargs["input"]
        stdout = (
            "_target_code,_rank,description,vocabulary_id,concept_id,concept_code,"
            "domain_id,standard_concept,_relationship,_related_vocabulary_id,"
            "_related_concept_code,_related_concept_name\n"
            "\tSNOMED//BRANCH,0,Branch,SNOMED,20,BRANCH,Visit,S,parent,SNOMED,ROOT,Root\n"
        )
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr("sumeds.enrich.subprocess.run", fake_run)
    row = (
        enrich_metadata(
            pl.LazyFrame({"code": ["LOCAL"], "parent_codes": [["SNOMED/BRANCH"]]}),
            EnrichmentConfig(postgres="postgresql://example/omop"),
        )
        .collect()
        .row(0, named=True)
    )
    assert len(calls) == 1
    assert row["concept_id"] is None
    assert row["parent_codes"] == ["SNOMED/BRANCH", "SNOMED//ROOT"]
    assert _names(row["parent_names"]) == {
        "SNOMED/BRANCH": "Branch",
        "SNOMED//ROOT": "Root",
    }


# Unit siblings with their stem as an in-dataset parent (rvandewater/alignEHR#47).
# ``LOINC/5803-2`` is a code of the table and a LOINC concept; ``MED//START//x``
# is a code of the table that no vocabulary holds.
_SIBLINGS = pl.LazyFrame(
    {
        "code": [
            "LOINC/5803-2",
            "LOINC/5803-2//units",
            "MED//START//x",
            "MED//START//x//mg",
        ],
        "parent_codes": [
            None,
            ["LOINC/5803-2"],
            ["SNOMED/PARENT"],
            ["MED//START//x", "SNOMED/PARENT"],
        ],
    }
)


def test_in_dataset_parents_are_kept(athena_csv: Path) -> None:
    for exclude in (False, True):
        config = EnrichmentConfig(csv_dir=athena_csv, exclude_self_parent_code=exclude)
        rows = {
            row["code"]: row
            for row in enrich_metadata(_SIBLINGS, config).collect().to_dicts()
        }

        # A parent that is another code of the table never identifies the code, so
        # it is never dropped as the code's own reference. It is still named.
        units = rows["LOINC/5803-2//units"]
        assert units["concept_id"] is None
        assert units["parent_codes"] == ["LOINC/5803-2"]
        assert _names(units["parent_names"]) == {"LOINC/5803-2": "Urine pH"}
        # A vocabulary reference still identifies the code; the stem keeps its place.
        mg = rows["MED//START//x//mg"]
        assert mg["concept_id"] == 100
        assert mg["parent_codes"] == [
            "MED//START//x",
            *(() if exclude else ("SNOMED/PARENT",)),
            "SNOMED//BRANCH",
            "SNOMED//ROOT",
        ]
        assert rows["LOINC/5803-2"]["concept_id"] == 300


def test_report_counts_in_dataset_parents_apart(
    athena_csv: Path, tmp_path: Path, capsys
) -> None:
    source = tmp_path / "codes.parquet"
    _SIBLINGS.collect().write_parquet(source)

    enrich_file(
        source,
        tmp_path / "out.parquet",
        EnrichmentConfig(csv_dir=athena_csv),
        verbose=True,
    )

    out = capsys.readouterr().out
    # LOINC/5803-2 is a code of the table, but LOINC holds it: a vocabulary
    # reference. MED//START//x is not a reference that was not found.
    assert "Existing parent references: 2 of 2 found (Athena 2, pack 0)" in out
    assert "In-dataset parents:         1 kept, not vocabulary references" in out
    assert "Same-dataset parent links:  2 -> 2" in out


def test_summary_parents_in_code_metadata_are_in_dataset_parents(
    meds_dataset: Path, athena_csv: Path, tmp_path: Path, capsys
) -> None:
    # GROUP is a stem row without events: the summary does not release it, but it
    # is still a code of the dataset.
    pl.DataFrame(
        {
            "code": ["A", "B", "C", "GROUP"],
            "modifier": ["main", "x", "z", None],
            "parent_codes": [
                ["GROUP", "SNOMED/PARENT"],
                None,
                None,
                ["SNOMED/PARENT"],
            ],
        }
    ).write_parquet(meds_dataset / "metadata" / "codes.parquet")

    output = summarize(
        meds_dataset,
        tmp_path / "summary.parquet",
        SummaryConfig(
            min_subjects=3,
            rare_code_action="drop",
            enrichment=EnrichmentConfig(
                csv_dir=athena_csv, exclude_self_parent_code=True
            ),
        ),
        verbose=True,
    )

    row = pl.read_parquet(output).row(0, named=True)
    assert row["code"] == "A"
    assert row["concept_id"] == 100
    assert row["parent_codes"] == ["GROUP", "SNOMED//BRANCH", "SNOMED//ROOT"]
    out = capsys.readouterr().out
    assert "Same-dataset parent links:  1 -> 1" in out
    assert "In-dataset parents:         1 kept, not vocabulary references" in out
