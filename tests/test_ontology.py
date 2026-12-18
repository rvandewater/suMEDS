from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import urllib.request
from pathlib import Path

import polars as pl
import pytest

from sumeds import EnrichmentConfig, OntologyPacks, enrich_file, enrich_metadata
from sumeds.cli import enrich_main
import sumeds.ontology
from sumeds.ontology import OntologyPackError, load_rules

ICD10CM = [
    ("A04", "Other bacterial intestinal infections", ""),
    ("A04.7", "Enterocolitis due to Clostridium difficile", "A04"),
    (
        "A04.72",
        "Enterocolitis due to C. difficile, not specified as recurrent",
        "A04.7",
    ),
    ("I10", "Essential (primary) hypertension", ""),
    ("I50", "Heart failure", ""),
    ("I50.2", "Systolic (congestive) heart failure", "I50"),
    ("I50.23", "Acute on chronic systolic (congestive) heart failure", "I50.2"),
]
PCS = [
    ("0", "Medical and Surgical", ""),
    ("0D", "Gastrointestinal System", "0"),
    ("0DT", "Resection", "0D"),
    ("0DTJ", "Appendix", "0DT"),
    ("0DTJ4", "Percutaneous Endoscopic", "0DTJ"),
    ("0DTJ4Z", "No Device", "0DTJ4"),
    ("0DTJ4ZZ", "Resection of Appendix, Percutaneous Endoscopic Approach", "0DTJ4Z"),
    ("0F", "Hepatobiliary System and Pancreas", "0"),
    ("B", "Imaging", ""),
]
LOINC = [
    ("2160-0", "Creatinine [Mass/volume] in Serum or Plasma", "ACTIVE"),
    ("8867-4", "Heart rate", "ACTIVE"),
]
# Synthetic ComponentHierarchyBySystem rows: 2160-0 sits on two paths.
LOINC_HIERARCHY = [
    ("", "1", "", "LP1-1", "{component}"),
    ("LP1-1", "1", "LP1-1", "LP2-9", "Chemistry"),
    ("LP1-1.LP2-9", "1", "LP2-9", "LP3-7", "Creatinine | Serum or Plasma"),
    ("LP1-1.LP2-9.LP3-7", "1", "LP3-7", "2160-0", "Creat SerPl-mCnc"),
    ("LP1-1", "2", "LP1-1", "LP4-5", "Renal function"),
    ("LP1-1.LP4-5", "1", "LP4-5", "2160-0", "Creat SerPl-mCnc"),
]


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _csv(header: list[str], rows: list[tuple]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8")


def _write_pack(
    root: Path,
    vocabulary: str,
    rows: list[tuple],
    *,
    key_length: int = 1,
    header: tuple[str, ...] = ("code", "description", "parent"),
    extra: dict | None = None,
    compress: bool = False,
    hierarchy: list[tuple] | None = None,
) -> None:
    directory = root / vocabulary / "test"
    directory.mkdir(parents=True)
    if hierarchy:
        (directory / "hierarchy").mkdir()
        groups_by_code: dict[str, list[tuple]] = {}
        for row in hierarchy:
            groups_by_code.setdefault(row[3][:2], []).append(row)
        hierarchy_shards = {}
        for key, items in groups_by_code.items():
            data = gzip.compress(
                _csv(
                    [
                        "PATH_TO_ROOT",
                        "SEQUENCE",
                        "IMMEDIATE_PARENT",
                        "CODE",
                        "CODE_TEXT",
                    ],
                    items,
                ),
                mtime=0,
            )
            (directory / "hierarchy" / f"{key}.csv.gz").write_bytes(data)
            hierarchy_shards[key] = {"file": f"{key}.csv.gz", "sha256": _sha(data)}
        extra = {
            **(extra or {}),
            "hierarchy": {
                "directory": "hierarchy",
                "code_column": "CODE",
                "path_column": "PATH_TO_ROOT",
                "path_separator": ".",
                "shard_key_length": 2,
                "shards": hierarchy_shards,
            },
        }
    groups: dict[str, list[tuple]] = {}
    for row in rows:
        groups.setdefault(row[0][:key_length], []).append(row)
    shards = {}
    for key, items in groups.items():
        data = _csv(list(header), items)
        if compress:
            data = gzip.compress(data, mtime=0)
        name = f"{key}.csv{'.gz' if compress else ''}"
        (directory / name).write_bytes(data)
        shards[key] = {"file": name, "rows": len(items), "sha256": _sha(data)}
    manifest = {
        "schema": "sumeds-ontology-pack/0.1",
        "vocabulary": vocabulary,
        "release": "test",
        "shard_key_length": key_length,
        **(extra or {}),
        "shards": shards,
    }
    text = json.dumps(manifest).encode()
    (directory / "manifest.json").write_bytes(text)
    _index(root)["vocabularies"][vocabulary] = {
        "manifest": f"{vocabulary}/test/manifest.json",
        "sha256": _sha(text),
    }


def _write_crosswalk(root: Path, dataset: str, name: str, data: bytes) -> None:
    directory = root / "crosswalks" / dataset
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.csv").write_bytes(data)
    manifest = {
        "schema": "sumeds-crosswalk/0.1",
        "dataset": dataset,
        "tables": {name: {"file": f"{name}.csv", "sha256": _sha(data)}},
    }
    text = json.dumps(manifest).encode()
    (directory / "manifest.json").write_bytes(text)
    _index(root)["crosswalks"][dataset] = {
        "manifest": f"crosswalks/{dataset}/manifest.json",
        "sha256": _sha(text),
    }


_INDEXES: dict[Path, dict] = {}


def _index(root: Path) -> dict:
    index = _INDEXES.setdefault(
        root,
        {"schema": "sumeds-ontologies/0.1", "vocabularies": {}, "crosswalks": {}},
    )
    (root / "index.json").write_text(json.dumps(index))
    return index


def _finish(root: Path) -> None:
    (root / "index.json").write_text(json.dumps(_INDEXES.pop(root)))


@pytest.fixture
def packs(tmp_path: Path) -> Path:
    root = tmp_path / "ontologies"
    root.mkdir()
    _write_pack(root, "ICD10CM", ICD10CM)
    _write_pack(
        root,
        "ICD10PCS",
        PCS,
        key_length=2,
        extra={"description_path": {"max_code_length": 6, "separator": " @ "}},
    )
    _write_pack(
        root,
        "LOINC",
        LOINC,
        key_length=2,
        header=("LOINC_NUM", "LONG_COMMON_NAME", "STATUS"),
        extra={
            "fields": {
                "code": "LOINC_NUM",
                "description": "LONG_COMMON_NAME",
                "parent": None,
            }
        },
        compress=True,
        hierarchy=LOINC_HIERARCHY,
    )
    _write_crosswalk(
        root,
        "demo",
        "lab_loinc",
        _csv(
            ["itemid", "source_table", "loinc_code", "loinc_long_common_name"],
            [
                ("100", "labevents", "2160-0", ""),
                ("100", "chartevents", "9999-9", ""),
                ("200", "labevents", "8867-4", ""),
            ],
        ),
    )
    _finish(root)
    return root


@pytest.fixture(autouse=True)
def isolated_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    cache = tmp_path / "cache"
    monkeypatch.setenv("XDG_CACHE_HOME", str(cache))
    monkeypatch.delenv("SUMEDS_ONTOLOGY_SOURCE", raising=False)
    return cache


ICD_RULES = {
    "schema": "sumeds-rules/0.1",
    "ontology": [
        {
            "id": "icd10cm",
            "pattern": r"^DIAGNOSIS//ICD//10//(?P<code>[A-Z][0-9][0-9A-Z]{1,5})$",
            "vocabulary": "ICD10CM",
            "normalize": [{"pattern": r"^(...)(.+)$", "replace": r"\1.\2"}],
            "validate": "pack",
        },
        {
            "id": "pcs",
            "pattern": r"^ICD10_PCS//(?P<code>[0-9A-Z]{1,7})$",
            "vocabulary": "ICD10PCS",
        },
    ],
}


def _enrich(frame: pl.DataFrame, packs: Path, rules: dict, **options) -> dict:
    config = EnrichmentConfig(rules=rules, ontology_source=str(packs), **options)
    result = enrich_metadata(frame.lazy(), config).collect()
    return {row["code"]: row for row in result.to_dicts()}


def _names(value: dict[str, str] | list[dict[str, str]] | None) -> dict | None:
    """A names map as a dict: Polars 2 reads it as one, Polars 1 as map entries."""

    if value is None or isinstance(value, dict):
        return value
    return {entry["key"]: entry["value"] for entry in value}


def test_rules_file_parses_every_rule_kind(tmp_path: Path) -> None:
    path = tmp_path / "rules.yaml"
    path.write_text(
        r"""schema: sumeds-rules/0.1
ontology:
  - id: icd9
    pattern: '^DIAGNOSIS//ICD//9//(?P<code>[0-9EV][0-9]{2,4})$'
    vocabulary: ICD9CM
    normalize:
      - {pattern: '^(E[0-9]{3})([0-9])$', replace: '\1.\2'}
      - {pattern: '^([0-9V][0-9]{2})([0-9]{1,2})$', replace: '\1.\2'}
crosswalk:
  - id: labs
    pattern: '^LAB//(?P<key>[0-9]+)//'
    table: demo/lab_loinc
    key_column: itemid
    code_column: loinc_code
    vocabulary: LOINC
    where: {source_table: labevents}
    validate: athena
hierarchy:
  - id: paths
    pattern: '^(?P<prefix>DIAGNOSIS//)(?P<path>.+)$'
    group: path
    separator: '|'
  - id: icd-prefix
    pattern: '^(?P<prefix>DIAGNOSIS//ICD10_CN//)(?P<code>.+)$'
    group: code
    mode: prefix
    ignore: '.'
    nearest_only: false
  - id: ontology-parents
    from_ontology: true
    rules: [icd9]
"""
    )
    rules = load_rules(path)
    icd9 = rules.ontology[0]
    assert icd9.validate == "pack"
    assert icd9.resolve("DIAGNOSIS//ICD//9//4019") == "401.9"
    assert icd9.resolve("DIAGNOSIS//ICD//9//E8889") == "E888.9"
    assert icd9.resolve("DIAGNOSIS//ICD//9//V5861") == "V58.61"
    assert icd9.resolve("DIAGNOSIS//ICD//9//042") == "042"
    assert icd9.resolve("DIAGNOSIS//ICD//10//I10") is None
    crosswalk = rules.crosswalk[0]
    assert crosswalk.key("LAB//51//mg") == "51"
    assert crosswalk.where == (("source_table", ("labevents",)),)
    paths, prefix, ontology = rules.hierarchy
    assert paths.mode == "separator" and paths.nearest_only
    assert paths.candidates("DIAGNOSIS//a|b|c") == ["DIAGNOSIS//a|b", "DIAGNOSIS//a"]
    assert prefix.candidates("DIAGNOSIS//ICD10_CN//I50.23") == [
        "DIAGNOSIS//ICD10_CN//I50.2",
        "DIAGNOSIS//ICD10_CN//I50",
        "DIAGNOSIS//ICD10_CN//I5",
        "DIAGNOSIS//ICD10_CN//I",
    ]
    assert ontology.mode == "ontology" and ontology.rules == ("icd9",)
    assert [rule.id for rule in rules.vocabulary_rules] == ["icd9", "labs"]


@pytest.mark.parametrize(
    ("rules", "message"),
    [
        ({"schema": "sumeds-rules/0.2"}, "schema"),
        ({"schema": "sumeds-rules/0.1", "extra": []}, "unknown rules keys"),
        (
            {
                "schema": "sumeds-rules/0.1",
                "ontology": [{"id": "a", "pattern": "^(x)$", "vocabulary": "V"}],
            },
            "named group",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "ontology": [{"id": "a", "pattern": "(?P<code>", "vocabulary": "V"}],
            },
            "regular expression",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "ontology": [
                    {
                        "id": "a",
                        "pattern": "(?P<code>x)",
                        "vocabulary": "V",
                        "validate": "maybe",
                    }
                ],
            },
            "validate",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "ontology": [
                    {
                        "id": "a",
                        "pattern": "(?P<code>x)",
                        "vocabulary": "V",
                        "normalize": [{"pattern": "(x)", "replace": r"\2"}],
                    }
                ],
            },
            "group reference",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "ontology": [
                    {"id": "a", "pattern": "(?P<code>x)", "vocabulary": "V"},
                    {"id": "a", "pattern": "(?P<code>y)", "vocabulary": "V"},
                ],
            },
            "duplicate rule id",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "hierarchy": [{"id": "h", "pattern": "(?P<p>.+)", "group": "p"}],
            },
            "mode: prefix",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "hierarchy": [
                    {
                        "id": "h",
                        "pattern": "(?P<p>.+)",
                        "group": "p",
                        "mode": "prefix",
                        "separator": "|",
                    }
                ],
            },
            "not valid with mode: prefix",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "hierarchy": [
                    {"id": "h", "pattern": "(?P<p>.+)", "group": "q", "separator": "|"}
                ],
            },
            "'group'",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "hierarchy": [{"id": "h", "from_ontology": True, "rules": ["nope"]}],
            },
            "unknown ontology rule ids",
        ),
        (
            {
                "schema": "sumeds-rules/0.1",
                "crosswalk": [
                    {
                        "id": "c",
                        "pattern": "(?P<key>x)",
                        "table": "../etc",
                        "key_column": "k",
                        "code_column": "c",
                        "vocabulary": "LOINC",
                    }
                ],
            },
            "<dataset>/<name>",
        ),
    ],
)
def test_rules_are_strict(rules: dict, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        load_rules(rules)


def test_pack_rule_fills_description_and_ancestors(packs: Path) -> None:
    frame = pl.DataFrame(
        {
            "code": [
                "DIAGNOSIS//ICD//10//I5023",
                "DIAGNOSIS//ICD//10//A047",
                "DIAGNOSIS//ICD//10//Z999",
                "ICD10_PCS//0DTJ4",
                "OTHER",
            ],
            "description": [None, "Keep me", None, None, None],
            "parent_codes": [None, ["ICD10CM/A04.7", "LOCAL"], None, None, ["KEEP"]],
        }
    )
    rows = _enrich(frame, packs, ICD_RULES)

    heart = rows["DIAGNOSIS//ICD//10//I5023"]
    assert (
        heart["description"] == "Acute on chronic systolic (congestive) heart failure"
    )
    assert heart["parent_codes"] == [
        "ICD10CM//I50.23",
        "ICD10CM//I50.2",
        "ICD10CM//I50",
    ]
    assert heart["vocabulary_id"] == "ICD10CM" and heart["concept_code"] == "I50.23"
    assert heart["concept_id"] is None
    kept = rows["DIAGNOSIS//ICD//10//A047"]
    assert kept["description"] == "Keep me"
    # Existing entries keep their spelling; the rule's own reference is not
    # repeated because ICD10CM/A04.7 already names it.
    assert kept["parent_codes"] == ["ICD10CM/A04.7", "LOCAL", "ICD10CM//A04"]
    unknown = rows["DIAGNOSIS//ICD//10//Z999"]
    assert unknown["description"] is None and unknown["parent_codes"] is None
    pcs = rows["ICD10_PCS//0DTJ4"]
    assert pcs["description"] == (
        "Medical and Surgical @ Gastrointestinal System @ Resection @ Appendix @ "
        "Percutaneous Endoscopic"
    )
    assert pcs["parent_codes"] == [
        "ICD10PCS//0DTJ4",
        "ICD10PCS//0DTJ",
        "ICD10PCS//0DT",
        "ICD10PCS//0D",
        "ICD10PCS//0",
    ]
    assert rows["OTHER"]["parent_codes"] == ["KEEP"]


def test_validate_none_tags_and_athena_without_source_skips(
    packs: Path, tmp_path: Path, capsys
) -> None:
    rules = {
        "schema": "sumeds-rules/0.1",
        "ontology": [
            {
                "id": "atc",
                "pattern": r"^MEDICATION//ATC//(?P<code>[A-Z0-9]+)$",
                "vocabulary": "ATC",
                "validate": "none",
            },
            {
                "id": "snomed",
                "pattern": r"^SNOMED//(?P<code>[0-9]+)$",
                "vocabulary": "SNOMED",
                "validate": "athena",
            },
        ],
    }
    frame = pl.DataFrame({"code": ["MEDICATION//ATC//B01AC06", "SNOMED//123"]})
    rows = _enrich(frame, packs, rules)
    assert rows["MEDICATION//ATC//B01AC06"]["parent_codes"] == ["ATC//B01AC06"]
    assert rows["MEDICATION//ATC//B01AC06"]["description"] is None
    assert rows["MEDICATION//ATC//B01AC06"]["vocabulary_id"] is None
    assert rows["SNOMED//123"]["parent_codes"] is None

    source = tmp_path / "codes.parquet"
    frame.write_parquet(source)
    enrich_file(
        source,
        tmp_path / "out.parquet",
        EnrichmentConfig(rules=rules, ontology_source=str(packs)),
        verbose=True,
    )
    out = capsys.readouterr().out
    assert "atc [ontology, ATC, none]: 1 matched, 0 validated" in out
    assert "1 tagged" in out
    assert "snomed [ontology, SNOMED, athena]: 1 matched, skipped" in out


def test_pack_rule_for_vocabulary_without_pack_fails(packs: Path) -> None:
    rules = {
        "schema": "sumeds-rules/0.1",
        "ontology": [
            {"id": "atc", "pattern": r"^ATC//(?P<code>.+)$", "vocabulary": "ATC"}
        ],
    }
    with pytest.raises(OntologyPackError, match="no public ontology pack"):
        _enrich(pl.DataFrame({"code": ["ATC//B01"]}), packs, rules)


def test_children_and_siblings_come_from_the_pack(packs: Path) -> None:
    rows = _enrich(
        pl.DataFrame({"code": ["DIAGNOSIS//ICD//10//I502", "ICD10_PCS//0DT"]}),
        packs,
        ICD_RULES,
        child_codes=True,
        sibling_codes=True,
        child_depth=1,
    )
    heart = rows["DIAGNOSIS//ICD//10//I502"]
    assert heart["child_codes"] == ["ICD10CM//I50.23"]
    assert heart["sibling_codes"] is None
    resection = rows["ICD10_PCS//0DT"]
    assert resection["child_codes"] == ["ICD10PCS//0DTJ"]
    # Children of every ancestor, here also of the section in another shard.
    assert resection["sibling_codes"] == ["ICD10PCS//0D", "ICD10PCS//0F"]


def test_hierarchy_rules_add_only_codes_of_the_table(packs: Path) -> None:
    rules = {
        **ICD_RULES,
        "hierarchy": [
            {
                "id": "paths",
                "pattern": r"^(?P<prefix>DX//)(?P<path>.+)$",
                "group": "path",
                "separator": "|",
            },
            {
                "id": "cn-prefix",
                "pattern": r"^(?P<prefix>CN//)(?P<code>.+)$",
                "group": "code",
                "mode": "prefix",
                "ignore": ".",
            },
            {
                "id": "cn-all",
                "pattern": r"^(?P<prefix>ALL//)(?P<code>.+)$",
                "group": "code",
                "mode": "prefix",
                "ignore": ".",
                "nearest_only": False,
            },
            {"id": "ontology", "from_ontology": True},
        ],
    }
    frame = pl.DataFrame(
        {
            "code": [
                "DX//a|b|c",
                "DX//a",
                "DX//x|y",
                "CN//I50.23",
                "CN//I50",
                "ALL//I50.23",
                "ALL//I50.2",
                "ALL//I50",
                "DIAGNOSIS//ICD//10//I5023",
                "DIAGNOSIS//ICD//10//I502",
                "DIAGNOSIS//ICD//10//I50",
                "DIAGNOSIS//ICD//10//I10",
            ],
            "parent_codes": [["EXISTING"], *([None] * 11)],
        }
    )
    rows = _enrich(frame, packs, rules)

    # Nearest existing ancestor, after existing parents; DX//a|b is not a code.
    assert rows["DX//a|b|c"]["parent_codes"] == ["EXISTING", "DX//a"]
    assert rows["DX//x|y"]["parent_codes"] is None
    assert rows["CN//I50.23"]["parent_codes"] == ["CN//I50"]
    assert rows["ALL//I50.23"]["parent_codes"] == ["ALL//I50.2", "ALL//I50"]
    # Vocabulary parents come first; the same-table parent is the nearest one.
    assert rows["DIAGNOSIS//ICD//10//I5023"]["parent_codes"] == [
        "ICD10CM//I50.23",
        "ICD10CM//I50.2",
        "ICD10CM//I50",
        "DIAGNOSIS//ICD//10//I502",
    ]
    assert rows["DIAGNOSIS//ICD//10//I502"]["parent_codes"][-1] == (
        "DIAGNOSIS//ICD//10//I50"
    )
    assert rows["DIAGNOSIS//ICD//10//I10"]["parent_codes"] == ["ICD10CM//I10"]
    codes = set(frame["code"])
    for row in rows.values():
        for parent in row["parent_codes"] or []:
            assert (
                parent in codes
                or parent.startswith("ICD10CM//")
                or parent == "EXISTING"
            )

    all_parents = {
        **rules,
        "hierarchy": [{"id": "ontology", "from_ontology": True, "nearest_only": False}],
    }
    rows = _enrich(frame, packs, all_parents)
    assert rows["DIAGNOSIS//ICD//10//I5023"]["parent_codes"][-2:] == [
        "DIAGNOSIS//ICD//10//I502",
        "DIAGNOSIS//ICD//10//I50",
    ]
    rows = _enrich(frame, packs, rules, parent_codes=False)
    assert rows["DX//a|b|c"]["parent_codes"] == ["EXISTING"]


def test_crosswalk_rules_tag_or_validate(packs: Path) -> None:
    crosswalk = {
        "id": "labs",
        "pattern": r"^LAB//(?P<key>[0-9]+)//",
        "table": "demo/lab_loinc",
        "key_column": "itemid",
        "code_column": "loinc_code",
        "vocabulary": "LOINC",
    }
    frame = pl.DataFrame({"code": ["LAB//100//mg/dL", "LAB//200//bpm", "LAB//300//x"]})
    tagged = _enrich(
        frame,
        packs,
        {
            "schema": "sumeds-rules/0.1",
            "crosswalk": [{**crosswalk, "validate": "none"}],
        },
    )
    # Without a filter, key 100 maps to two codes and both are tagged.
    assert tagged["LAB//100//mg/dL"]["parent_codes"] == [
        "LOINC//2160-0",
        "LOINC//9999-9",
    ]
    assert tagged["LAB//300//x"]["parent_codes"] is None

    validated = _enrich(
        frame,
        packs,
        {
            "schema": "sumeds-rules/0.1",
            "crosswalk": [{**crosswalk, "where": {"source_table": "labevents"}}],
        },
    )
    creatinine = validated["LAB//100//mg/dL"]
    assert creatinine["description"] == "Creatinine [Mass/volume] in Serum or Plasma"
    assert creatinine["parent_codes"] == ["LOINC//2160-0"]
    assert validated["LAB//200//bpm"]["description"] == "Heart rate"


@pytest.fixture
def athena_icd(tmp_path: Path) -> Path:
    directory = tmp_path / "athena_icd"
    directory.mkdir()
    pl.DataFrame(
        [
            (1, "Athena enterocolitis", "Condition", "ICD10CM", "A04.7", None, None),
            (
                5,
                "Athena intestinal infections",
                "Condition",
                "ICD10CM",
                "A04",
                None,
                None,
            ),
            (2, "Athena heart failure", "Condition", "ICD10CM", "I50", None, None),
            (3, "Local concept", "Observation", "LOCAL", "X1", "S", None),
            (4, "Rule target", "Observation", "LOCAL", "X2", "S", None),
        ],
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
        [(4, 3, 1)],
        schema=[
            "ancestor_concept_id",
            "descendant_concept_id",
            "min_levels_of_separation",
        ],
        orient="row",
    ).write_csv(directory / "CONCEPT_ANCESTOR.csv", separator="\t")
    return directory


def test_athena_first_then_packs(packs: Path, athena_icd: Path) -> None:
    rules = {
        **ICD_RULES,
        "ontology": [
            *ICD_RULES["ontology"],
            {
                "id": "local",
                "pattern": r"^LOCAL//(?P<code>X1)//end$",
                "vocabulary": "LOCAL",
                "normalize": [{"pattern": "X1", "replace": "X2"}],
                "validate": "athena",
            },
        ],
    }
    frame = pl.DataFrame(
        {
            "code": [
                "DIAGNOSIS//ICD//10//A047",
                "DIAGNOSIS//ICD//10//I5023",
                "LOCAL//X1//end",
                "LOCAL//X1",
            ]
        }
    )
    rows = _enrich(frame, packs, rules, csv_dir=athena_icd)

    athena = rows["DIAGNOSIS//ICD//10//A047"]
    assert athena["description"] == "Athena enterocolitis"
    assert athena["concept_id"] == 1
    # Athena has no ICD-10-CM hierarchy; the pack adds the ancestors.
    assert athena["parent_codes"] == ["ICD10CM//A04.7", "ICD10CM//A04"]
    pack = rows["DIAGNOSIS//ICD//10//I5023"]
    assert pack["concept_id"] is None
    assert pack["description"].startswith("Acute on chronic")
    # The rule beats the heuristic VOCAB//CODE parse (which would give X1).
    assert rows["LOCAL//X1//end"]["concept_id"] == 4
    assert rows["LOCAL//X1//end"]["parent_codes"] == ["LOCAL//X2"]
    assert rows["LOCAL//X1"]["concept_id"] == 3
    assert rows["LOCAL//X1"]["parent_codes"] == ["LOCAL//X2"]


def test_parent_reference_rank_still_excludes_self(
    packs: Path, athena_icd: Path
) -> None:
    frame = pl.DataFrame(
        {"code": ["SOMETHING"], "parent_codes": [[None, "LOCAL/X1", "KEEP"]]}
    )
    rows = _enrich(
        frame, packs, ICD_RULES, csv_dir=athena_icd, exclude_self_parent_code=True
    )
    assert rows["SOMETHING"]["concept_id"] == 3
    assert rows["SOMETHING"]["parent_codes"] == ["KEEP", "LOCAL//X2"]
    retained = _enrich(frame, packs, ICD_RULES, csv_dir=athena_icd)
    assert retained["SOMETHING"]["parent_codes"] == [
        None,
        "LOCAL/X1",
        "KEEP",
        "LOCAL//X2",
    ]


class _FakeRemote:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.requests: list[str] = []

    def __call__(self, request, timeout=None):
        url = request.full_url
        self.requests.append(url)
        relative = url.split("/ontologies/", 1)[1]
        return io.BytesIO(
            (self.root / urllib.request.url2pathname(relative)).read_bytes()
        )


REMOTE = "https://example.org/repo/main/ontologies"


def test_remote_fetches_only_needed_shards_and_caches(
    packs: Path, monkeypatch: pytest.MonkeyPatch, isolated_cache: Path
) -> None:
    remote = _FakeRemote(packs)
    monkeypatch.setattr(sumeds.ontology._OPENER, "open", remote)
    client = OntologyPacks(REMOTE)
    entries = client.lookup("ICD10CM", ["I50.23", "Z99"])
    assert set(entries) == {"I50.23"}
    assert entries["I50.23"].ancestors == ("I50.2", "I50")
    # No Z shard exists, so only the I shard is fetched.
    fetched = sorted(url.rsplit("/", 1)[1] for url in remote.requests)
    assert fetched == ["I.csv", "index.json", "manifest.json"]
    assert client.stats["ICD10CM"]["shards"] == 1
    assert (isolated_cache / "sumeds" / "ontologies").is_dir()

    # Offline: the cache serves the same lookup without any request.
    remote.requests.clear()
    offline = OntologyPacks(REMOTE, offline=True)
    assert set(offline.lookup("ICD10CM", ["I50.23"])) == {"I50.23"}
    assert remote.requests == []
    with pytest.raises(OntologyPackError, match="not in the ontology cache"):
        offline.lookup("ICD10CM", ["A04.7"])

    # A file:// URL reads in place, like a directory.
    local = OntologyPacks(packs.as_uri())
    assert local.lookup("ICD10CM", ["A04.72"])["A04.72"].ancestors == ("A04.7", "A04")


def test_a_tag_is_only_a_fallback_for_a_later_validated_rule(packs: Path) -> None:
    rules = {
        "schema": "sumeds-rules/0.1",
        "ontology": [
            {
                "id": "tag-first",
                "pattern": "^DX//(?P<code>.+)$",
                "vocabulary": "ICD10CM",
                "normalize": [{"pattern": "^(.+)$", "replace": "TAG-\\1"}],
                "validate": "none",
            },
            {
                "id": "pack-second",
                "pattern": "^DX//(?P<code>...)(?P<rest>.*)$",
                "vocabulary": "ICD10CM",
                "normalize": [{"pattern": "^(.+)$", "replace": "\\1"}],
            },
        ],
    }
    rows = _enrich(pl.DataFrame({"code": ["DX//I50", "DX//ZZZ"]}), packs, rules)
    # I50 is in the pack, so the second rule's validated code wins over the tag.
    assert rows["DX//I50"]["concept_code"] == "I50"
    assert rows["DX//I50"]["parent_codes"] == ["ICD10CM//I50"]
    # ZZZ validates nowhere, so the first rule's tag is used.
    assert rows["DX//ZZZ"]["parent_codes"] == ["ICD10CM//TAG-ZZZ"]
    assert rows["DX//ZZZ"]["concept_code"] is None


def test_a_code_is_never_its_own_parent(packs: Path) -> None:
    rules = {
        "schema": "sumeds-rules/0.1",
        "ontology": [
            {
                "id": "double",
                "pattern": "^ICD10CM//(?P<code>.+)$",
                "vocabulary": "ICD10CM",
            },
            {
                "id": "single",
                "pattern": "^ICD10CM/(?P<code>[^/].*)$",
                "vocabulary": "ICD10CM",
            },
        ],
    }
    frame = pl.DataFrame({"code": ["ICD10CM//I50.23", "ICD10CM/I50.23"]})
    rows = _enrich(frame, packs, rules)
    for code in frame["code"]:
        assert rows[code]["concept_code"] == "I50.23"
        assert rows[code]["description"] is not None
        assert rows[code]["parent_codes"] == ["ICD10CM//I50.2", "ICD10CM//I50"]


def test_default_source_is_a_pinned_release(
    packs: Path, monkeypatch: pytest.MonkeyPatch, isolated_cache: Path
) -> None:
    from sumeds import ontology

    monkeypatch.delenv(ontology.SOURCE_ENV, raising=False)
    assert re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", ontology.DEFAULT_REF)
    assert ontology.DATA_REPOSITORY in ontology.DEFAULT_SOURCE
    remote = _FakeRemote(packs)
    monkeypatch.setattr(sumeds.ontology._OPENER, "open", remote)

    # The default release refuses an index whose digest is not the pinned one.
    with pytest.raises(OntologyPackError, match="sha256 mismatch for .*index.json"):
        OntologyPacks().vocabularies()

    pinned = hashlib.sha256((packs / "index.json").read_bytes()).hexdigest()
    monkeypatch.setattr(ontology, "DEFAULT_INDEX_SHA256", pinned)
    client = OntologyPacks()
    assert "ICD10CM" in client.vocabularies()
    assert client.describe() == (
        f"{ontology.DATA_REPOSITORY}@{ontology.DEFAULT_REF}, index sha256 pinned"
    )
    assert remote.requests[0].startswith(
        f"https://raw.githubusercontent.com/{ontology.DATA_REPOSITORY}/"
        f"{ontology.DEFAULT_REF}/ontologies/"
    )
    # A pinned index is immutable, so a cached copy serves offline runs.
    assert "ICD10CM" in OntologyPacks(offline=True).vocabularies()


def test_online_runs_reuse_cached_manifests_that_match_the_index(
    packs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sumeds import ontology

    remote = _FakeRemote(packs)
    monkeypatch.setattr(sumeds.ontology._OPENER, "open", remote)
    monkeypatch.setattr(
        ontology, "DEFAULT_INDEX_SHA256", _sha((packs / "index.json").read_bytes())
    )

    def fetched(client: OntologyPacks) -> list[str]:
        remote.requests.clear()
        assert set(client.lookup("ICD10CM", ["I50.23"])) == {"I50.23"}
        assert client.crosswalk("demo/lab_loinc")
        return sorted(url.split("/ontologies/", 1)[1] for url in remote.requests)

    everything = [
        "ICD10CM/test/I.csv",
        "ICD10CM/test/manifest.json",
        "crosswalks/demo/lab_loinc.csv",
        "crosswalks/demo/manifest.json",
        "index.json",
    ]
    assert fetched(OntologyPacks()) == everything
    # The pinned release is read from the cache on the next online run, manifests included.
    assert fetched(OntologyPacks()) == []

    # Another source fetches its index again, and reuses every manifest that matches it ...
    assert fetched(OntologyPacks(REMOTE)) == everything
    assert fetched(OntologyPacks(REMOTE)) == ["index.json"]

    # ... until a manifest changes and the index lists its new digest.
    manifest = packs / "ICD10CM" / "test" / "manifest.json"
    manifest.write_bytes(manifest.read_bytes().replace(b'"test"', b'"test2"'))
    index = json.loads((packs / "index.json").read_text())
    index["vocabularies"]["ICD10CM"]["sha256"] = _sha(manifest.read_bytes())
    (packs / "index.json").write_text(json.dumps(index))
    assert fetched(OntologyPacks(REMOTE)) == [
        "ICD10CM/test/manifest.json",
        "index.json",
    ]


def test_sources_are_described_without_paths_or_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sumeds.ontology import describe_source

    assert describe_source() == "rvandewater/sumeds-ontologies@v0.2.0"
    assert describe_source(ref="v9.9.9") == "rvandewater/sumeds-ontologies@v9.9.9"
    assert describe_source("/home/me/ontologies") == "local"
    assert describe_source("file:///home/me/ontologies") == "local"
    assert (
        describe_source("https://me:token@mirror.example.org:8443/o?sig=1#x")
        == "https://mirror.example.org:8443/o"
    )
    monkeypatch.setenv("SUMEDS_ONTOLOGY_SOURCE", "/srv/ontologies")
    assert describe_source() == "local"


def test_unpinned_ref_warns_and_explicit_source_does_not(
    packs: Path, monkeypatch: pytest.MonkeyPatch, recwarn
) -> None:
    from sumeds import ontology

    monkeypatch.delenv(ontology.SOURCE_ENV, raising=False)
    with pytest.warns(UserWarning, match="not a release tag"):
        branch = OntologyPacks(ref="main")
    assert branch.index_sha256 is None
    OntologyPacks(ref="0123456789abcdef0123456789abcdef01234567")
    OntologyPacks(str(packs), ref="main")
    assert not [w for w in recwarn if issubclass(w.category, UserWarning)]


def test_checksum_mismatch_is_an_error(packs: Path) -> None:
    shard = packs / "ICD10CM" / "test" / "I.csv"
    shard.write_bytes(shard.read_bytes().replace(b"Heart failure", b"Heart fail"))
    with pytest.raises(OntologyPackError, match="sha256 mismatch"):
        OntologyPacks(str(packs)).lookup("ICD10CM", ["I50"])


def test_environment_source_and_cli(
    packs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text(
        "schema: sumeds-rules/0.1\n"
        "ontology:\n"
        "  - id: icd10cm\n"
        "    pattern: '^DX//(?P<code>[A-Z][0-9]{2}[.0-9]*)$'\n"
        "    vocabulary: ICD10CM\n"
        "hierarchy:\n"
        "  - {id: ontology, from_ontology: true}\n"
    )
    source = tmp_path / "codes.csv"
    source.write_text("code,description\nDX//I50.2,\nDX//I50,\nDX//Q00,\n")
    output = tmp_path / "out.parquet"
    monkeypatch.setenv("SUMEDS_ONTOLOGY_SOURCE", str(packs))
    assert (
        enrich_main([str(source), "-o", str(output), "--rules", str(rules_path)]) == 0
    )
    out = capsys.readouterr().out
    assert "icd10cm [ontology, ICD10CM, pack]: 3 matched, 2 validated" in out
    assert "ontology [ontology]: 1 parents added to 1 codes" in out
    assert "Same-dataset parent links:  0 -> 1" in out
    # DX//I50 is a same-table parent: its own row carries its description.
    assert "Parent codes (all entries): 0 -> 4 (3 named)" in out
    assert re.search(r"Descriptions +0 -> +2 ", out)
    result = {row["code"]: row for row in pl.read_parquet(output).to_dicts()}
    assert result["DX//I50.2"]["parent_codes"] == [
        "ICD10CM//I50.2",
        "ICD10CM//I50",
        "DX//I50",
    ]

    with pytest.raises(SystemExit):
        enrich_main([str(source), "-o", str(output)])
    assert "--rules is required" in capsys.readouterr().err


def test_config_accepts_rules_alone(tmp_path: Path) -> None:
    from sumeds import SummaryConfig

    rules = tmp_path / "conf" / "rules.yaml"
    rules.parent.mkdir()
    rules.write_text("schema: sumeds-rules/0.1\n")
    path = tmp_path / "conf" / "summary.yaml"
    path.write_text(
        "enrichment:\n"
        "  rules: rules.yaml\n"
        "  ontology_source: packs\n"
        "  ontology_ref: v1\n"
        "  offline: true\n"
    )
    config = SummaryConfig.from_yaml(path).enrichment
    assert config.csv_dir is None and config.postgres is None
    assert config.rules == load_rules(rules)
    assert config.ontology_source == str(tmp_path / "conf" / "packs")
    assert config.ontology_ref == "v1" and config.offline is True
    with pytest.raises(ValueError, match="exactly one"):
        EnrichmentConfig()
    with pytest.raises(ValueError, match="offline"):
        EnrichmentConfig(rules=rules, offline="yes")  # type: ignore[arg-type]


def test_summary_reports_rules(meds_dataset: Path, tmp_path: Path, capsys) -> None:
    from sumeds import SummaryConfig, summarize

    rules = {
        "schema": "sumeds-rules/0.1",
        "ontology": [
            {
                "id": "letters",
                "pattern": "^(?P<code>[A-Z])$",
                "vocabulary": "TEST",
                "validate": "none",
            }
        ],
    }
    output = summarize(
        meds_dataset,
        tmp_path / "summary.parquet",
        SummaryConfig(min_subjects=3, enrichment=EnrichmentConfig(rules=rules)),
        verbose=True,
    )
    rows = {row["code"]: row for row in pl.read_parquet(output).to_dicts()}
    assert "TEST//A" in rows["A"]["parent_codes"]
    assert rows["__RARE__"]["parent_codes"] is None
    out = capsys.readouterr().out
    assert "letters [ontology, TEST, none]: 1 matched, 0 validated" in out


# The ontologies/ folder of a sumeds-ontologies checkout at the pinned release
# (CI clones it); the test is skipped when the variable is unset.
RELEASE_PACKS = os.environ.get("SUMEDS_ONTOLOGIES_DIR")


@pytest.mark.skipif(
    not RELEASE_PACKS, reason="SUMEDS_ONTOLOGIES_DIR is not set to a release checkout"
)
def test_pinned_release_packs_are_complete_and_verified() -> None:
    from sumeds import ontology

    release_packs = Path(RELEASE_PACKS)
    index_bytes = (release_packs / "index.json").read_bytes()
    assert _sha(index_bytes) == ontology.DEFAULT_INDEX_SHA256
    index = json.loads(index_bytes)
    for entry in [*index["vocabularies"].values(), *index["crosswalks"].values()]:
        manifest_path = release_packs / entry["manifest"]
        assert _sha(manifest_path.read_bytes()) == entry["sha256"]
        manifest = json.loads(manifest_path.read_text())
        files = manifest.get("shards") or manifest["tables"]
        for item in files.values():
            data = (manifest_path.parent / item["file"]).read_bytes()
            assert _sha(data) == item["sha256"], item["file"]
        hierarchy = manifest.get("hierarchy") or {"shards": {}}
        for item in hierarchy["shards"].values():
            folder = manifest_path.parent / hierarchy["directory"]
            assert _sha((folder / item["file"]).read_bytes()) == item["sha256"]
    client = OntologyPacks(str(release_packs))
    assert client.lookup("ICD10CM", ["I50.23"])["I50.23"].ancestors == ("I50.2", "I50")
    pcs = client.lookup("ICD10PCS", ["0DTJ4"])["0DTJ4"]
    assert pcs.description.startswith("Medical and Surgical @ Gastrointestinal System")
    assert client.lookup("ICD9CM", ["401.9"])["401.9"].ancestors == ("401",)
    assert client.lookup("ICD9Proc", ["39.61"])["39.61"].ancestors == ("39.6", "39")
    if "LOINC" in index["vocabularies"]:
        assert client.lookup("LOINC", ["2160-0"])["2160-0"].description
        creatinine = client.lookup("LOINC", ["2160-0"], hierarchy=True)["2160-0"]
        named = dict(zip(creatinine.ancestors, creatinine.ancestor_names))
        assert named["LP14355-9"] == "Creatinine"
    assert client.lookup("ICD9Proc", ["84.82"])["84.82"].ancestors == ("84.8", "84")


def test_report_counts_only_new_same_table_parents(
    packs: Path, tmp_path: Path, capsys
) -> None:
    rules = {
        "schema": "sumeds-rules/0.1",
        "hierarchy": [
            {
                "id": "paths",
                "pattern": r"^(?P<prefix>DX//)(?P<path>.+)$",
                "group": "path",
                "separator": "|",
            }
        ],
    }
    source = tmp_path / "codes.parquet"
    pl.DataFrame(
        {
            "code": ["DX//a", "DX//a|b", "DX//a|c"],
            "parent_codes": [None, ["DX//a"], None],
        }
    ).write_parquet(source)
    enrich_file(
        source,
        tmp_path / "out.parquet",
        EnrichmentConfig(rules=rules, ontology_source=str(packs)),
        verbose=True,
    )
    out = capsys.readouterr().out
    assert "paths [separator]: 1 parents added to 1 codes" in out
    assert "Same-dataset parent links:  1 -> 2" in out
    assert "Ontology files used" not in out
    result = pl.read_parquet(tmp_path / "out.parquet")
    assert result["parent_codes"].to_list() == [None, ["DX//a"], ["DX//a"]]


def test_every_added_parent_comes_with_its_name(packs: Path, tmp_path: Path) -> None:
    frame = pl.DataFrame(
        {
            "code": [
                "DIAGNOSIS//ICD//10//I5023",
                "DIAGNOSIS//ICD//10//A047",
                "ICD10_PCS//0DT",
                "OTHER",
            ],
            "parent_codes": [None, ["ICD10CM/A04.7", "LOCAL"], None, ["KEEP"]],
        }
    )
    rows = _enrich(frame, packs, ICD_RULES)
    assert _names(rows["DIAGNOSIS//ICD//10//I5023"]["parent_names"]) == {
        "ICD10CM//I50.23": "Acute on chronic systolic (congestive) heart failure",
        "ICD10CM//I50.2": "Systolic (congestive) heart failure",
        "ICD10CM//I50": "Heart failure",
    }
    # An existing entry gets the name of the code it names, keyed as the list
    # spells it; LOCAL has none, so it is left out.
    a047 = {
        "ICD10CM/A04.7": "Enterocolitis due to Clostridium difficile",
        "ICD10CM//A04": "Other bacterial intestinal infections",
    }
    assert _names(rows["DIAGNOSIS//ICD//10//A047"]["parent_names"]) == a047
    assert _names(rows["ICD10_PCS//0DT"]["parent_names"]) == {
        "ICD10PCS//0DT": ("Medical and Surgical @ Gastrointestinal System @ Resection"),
        "ICD10PCS//0D": "Medical and Surgical @ Gastrointestinal System",
        "ICD10PCS//0": "Medical and Surgical",
    }
    assert _names(rows["OTHER"]["parent_names"]) == {}

    # Names survive a CSV round trip (JSON objects, as names may contain "|"),
    # and a second run keeps them.
    source = tmp_path / "codes.parquet"
    frame.write_parquet(source)
    config = EnrichmentConfig(rules=ICD_RULES, ontology_source=str(packs))
    enrich_file(source, tmp_path / "once.csv", config)
    text = (tmp_path / "once.csv").read_text()
    assert '""ICD10CM//I50.2"": ""Systolic (congestive) heart failure""' in text
    csv_names = {
        row["code"]: row["parent_names"]
        for row in pl.read_csv(tmp_path / "once.csv").to_dicts()
    }
    assert json.loads(csv_names["DIAGNOSIS//ICD//10//A047"]) == a047
    enrich_file(tmp_path / "once.csv", tmp_path / "twice.parquet", config)
    again = {
        row["code"]: row
        for row in pl.read_parquet(tmp_path / "twice.parquet").to_dicts()
    }
    assert _names(again["DIAGNOSIS//ICD//10//A047"]["parent_names"]) == a047


LAB_RULES = {
    "schema": "sumeds-rules/0.1",
    "crosswalk": [
        {
            "id": "labs",
            "pattern": r"^LAB//(?P<key>[0-9]+)//",
            "table": "demo/lab_loinc",
            "key_column": "itemid",
            "code_column": "loinc_code",
            "vocabulary": "LOINC",
            "where": {"source_table": "labevents"},
        }
    ],
}


def test_loinc_parts_are_opt_in_and_named(packs: Path, tmp_path: Path) -> None:
    frame = pl.DataFrame(
        {"code": ["LAB//100//mg/dL"], "description": ["Creatinine (dataset text)"]}
    )
    plain = _enrich(frame, packs, LAB_RULES)["LAB//100//mg/dL"]
    # The dataset keeps its description; the LOINC code travels with its name.
    assert plain["description"] == "Creatinine (dataset text)"
    assert plain["parent_codes"] == ["LOINC//2160-0"]
    assert _names(plain["parent_names"]) == {
        "LOINC//2160-0": "Creatinine [Mass/volume] in Serum or Plasma"
    }

    parts = _enrich(frame, packs, LAB_RULES, loinc_hierarchy=True)["LAB//100//mg/dL"]
    assert parts["parent_codes"] == [
        "LOINC//2160-0",
        "LOINC//LP3-7",
        "LOINC//LP2-9",
        "LOINC//LP1-1",
        "LOINC//LP4-5",
    ]
    assert _names(parts["parent_names"]) == {
        "LOINC//2160-0": "Creatinine [Mass/volume] in Serum or Plasma",
        "LOINC//LP3-7": "Creatinine | Serum or Plasma",
        "LOINC//LP2-9": "Chemistry",
        "LOINC//LP1-1": "{component}",
        "LOINC//LP4-5": "Renal function",
    }
    client = OntologyPacks(str(packs))
    entry = client.lookup("LOINC", ["2160-0", "8867-4"], hierarchy=True)
    assert entry["8867-4"].ancestors == ()
    assert client.stats["LOINC hierarchy"]["shards"] == 2  # "21" and "LP" only


def test_no_packs_uses_athena_only(
    packs: Path,
    athena_icd: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys,
) -> None:
    def no_packs(*args, **kwargs):
        raise AssertionError("packs must not be fetched with packs disabled")

    monkeypatch.setattr("sumeds.enrich.OntologyPacks", no_packs)
    rules = {**ICD_RULES, "crosswalk": LAB_RULES["crosswalk"]}
    frame = pl.DataFrame({"code": ["DIAGNOSIS//ICD//10//A047", "LAB//100//mg/dL"]})
    config = EnrichmentConfig(rules=rules, csv_dir=athena_icd, packs=False)
    result = enrich_metadata(frame.lazy(), config).collect()
    rows = {row["code"]: row for row in result.to_dicts()}
    athena = rows["DIAGNOSIS//ICD//10//A047"]
    assert athena["concept_id"] == 1
    # Athena keeps the ICD hierarchy only as "Is a" links; the valid shorter code
    # is added as the parent, as the pack would.
    assert athena["parent_codes"] == ["ICD10CM//A04.7", "ICD10CM//A04"]
    assert _names(athena["parent_names"]) == {
        "ICD10CM//A04.7": "Athena enterocolitis",
        "ICD10CM//A04": "Athena intestinal infections",
    }
    assert rows["LAB//100//mg/dL"]["parent_codes"] is None

    source = tmp_path / "codes.parquet"
    frame.write_parquet(source)
    rules_path = tmp_path / "rules.json"
    rules_path.write_text(json.dumps(rules))
    assert (
        enrich_main(
            [
                str(source),
                "-o",
                str(tmp_path / "out.parquet"),
                "--athena-csv",
                str(athena_icd),
                "--rules",
                str(rules_path),
                "--no-packs",
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    assert "labs [crosswalk, LOINC, pack]: 0 matched, skipped (packs disabled)" in out
    with pytest.raises(ValueError, match="packs: false needs an Athena source"):
        EnrichmentConfig(rules=rules, packs=False)


# OMOP-style codes: in the local vocabulary and the packs (I50.23), only in the packs
# (A04.72, 2160-0), only in the local vocabulary (SNOMED), in neither.
OMOP_CODES = [
    "ICD10CM//I50.23",
    "ICD10CM//A04.72",
    "SNOMED//100",
    "LOINC//2160-0",
    "OMOP_measurement//foo",
]


def _partial_enrichment(
    packs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Path, Path]:
    """A MEDS root enriched with --soft-fail while the packs cannot be downloaded."""

    vocabulary = tmp_path / "omop_pre_meds"
    vocabulary.mkdir()
    pl.DataFrame(
        [
            (1, "Athena HF acute", "ICD10CM", "I50.23", None),
            (2, "Athena HF systolic", "ICD10CM", "I50.2", None),
            (3, "Athena HF", "ICD10CM", "I50", None),
            (10, "Snomed child", "SNOMED", "100", "S"),
            (11, "Snomed parent", "SNOMED", "101", "S"),
            (12, "Snomed root", "SNOMED", "102", "S"),
        ],
        schema=[
            "concept_id",
            "concept_name",
            "vocabulary_id",
            "concept_code",
            "standard_concept",
        ],
        orient="row",
    ).with_columns(
        domain_id=pl.lit("Condition"), invalid_reason=pl.lit(None, pl.String)
    ).write_csv(vocabulary / "CONCEPT.csv", separator="\t")
    pl.DataFrame(
        [(11, 10, 1), (12, 10, 2), (12, 11, 1)],
        schema=[
            "ancestor_concept_id",
            "descendant_concept_id",
            "min_levels_of_separation",
        ],
        orient="row",
    ).write_csv(vocabulary / "CONCEPT_ANCESTOR.csv", separator="\t")
    metadata = tmp_path / "meds" / "metadata"
    metadata.mkdir(parents=True)
    pl.DataFrame(
        {"code": OMOP_CODES, "description": [None, None, None, None, "kept"]},
        schema={"code": pl.String, "description": pl.String},
    ).with_columns(parent_codes=pl.lit(None, pl.List(pl.String))).write_parquet(
        metadata / "codes.parquet"
    )
    (metadata / "dataset.json").write_text('{"dataset_name": "OMOP_DEMO"}')
    rules = tmp_path / "omop_rules.yaml"
    rules.write_text("schema: sumeds-rules/0.1\n")
    monkeypatch.setenv("SUMEDS_ONTOLOGY_SOURCE", str(packs))

    def no_network(self, relative, *args, **kwargs):
        raise OntologyPackError(f"could not download {relative}: no network")

    with monkeypatch.context() as offline:
        offline.setattr(OntologyPacks, "_get", no_network)
        argv = [str(metadata / "codes.parquet"), "-o", str(metadata / "codes.parquet")]
        argv += ["--athena-csv", str(vocabulary), "--rules", str(rules)]
        assert enrich_main([*argv, "--soft-fail", "--no-verbose"]) == 0
    return metadata, vocabulary, rules


def test_a_partial_enrichment_keeps_the_local_vocabulary_and_completes_later(
    packs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    # One run with every source, for comparison.
    single = tmp_path / "single.parquet"
    metadata, vocabulary, rules = _partial_enrichment(packs, tmp_path, monkeypatch)
    codes, dataset_json = metadata / "codes.parquet", metadata / "dataset.json"
    unenriched = pl.DataFrame(
        {"code": OMOP_CODES, "description": [None, None, None, None, "kept"]},
        schema={"code": pl.String, "description": pl.String},
    ).with_columns(parent_codes=pl.lit(None, pl.List(pl.String)))
    unenriched.write_parquet(tmp_path / "unenriched.parquet")
    config = EnrichmentConfig(rules=rules, csv_dir=vocabulary)
    enrich_file(tmp_path / "unenriched.parquet", single, config)

    # Without the packs, the local vocabulary's parents are there all the same ...
    rows = {row["code"]: row for row in pl.read_parquet(codes).to_dicts()}
    assert rows["SNOMED//100"]["parent_codes"] == ["SNOMED//101", "SNOMED//102"]
    assert rows["ICD10CM//I50.23"]["parent_codes"] == [
        "ICD10CM//I50",
        "ICD10CM//I50.2",
    ]
    assert rows["ICD10CM//A04.72"]["description"] is None  # only a pack has it
    # ... and the record says what is missing, and how to add it.
    record = json.loads(dataset_json.read_text())["sumeds_enrichment"]
    assert record["enriched"] is True and record["status"] == "partial"
    assert record["sources"] == {
        "athena": {"status": "applied"},
        "rules": {"status": "applied"},
        "packs": {
            "status": "failed",
            "error": "OntologyPackError: could not download index.json: no network",
        },
    }
    assert record["retry"] == "suMEDS-enrich <MEDS_ROOT> --rules <RULES_FILE>"
    root = metadata.parent
    assert f"    suMEDS-enrich {root} --rules {rules}\n" in capsys.readouterr().err

    # The local vocabulary is gone (an ETL's intermediates); the packs are back.
    shutil.rmtree(vocabulary)
    completion = [str(root), "--rules", str(rules), "--no-verbose"]
    assert enrich_main(completion) == 0
    assert pl.read_parquet(codes).equals(pl.read_parquet(single))
    assert pl.read_parquet(codes)["description"].null_count() == 0  # packs added
    record = json.loads(dataset_json.read_text())["sumeds_enrichment"]
    assert record["status"] == "complete" and record["athena"] is True
    assert {name: entry["status"] for name, entry in record["sources"].items()} == {
        "athena": "applied",
        "rules": "applied",
        "packs": "applied",
    }
    assert "retry" not in record
    assert [run["status"] for run in record["history"]] == ["partial"]

    # Completing a complete enrichment changes nothing, not even the record's time.
    before = codes.read_bytes(), dataset_json.read_bytes()
    assert enrich_main(completion) == 0
    assert (codes.read_bytes(), dataset_json.read_bytes()) == before


def test_a_failed_completion_leaves_the_files_and_strict_fails(
    packs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    metadata, vocabulary, rules = _partial_enrichment(packs, tmp_path, monkeypatch)
    codes, dataset_json = metadata / "codes.parquet", metadata / "dataset.json"
    before = codes.read_bytes(), dataset_json.read_bytes()
    monkeypatch.setenv("SUMEDS_ONTOLOGY_SOURCE", str(tmp_path / "no-packs"))
    completion = [str(metadata.parent), "--rules", str(rules), "--no-verbose"]
    # Still no packs: a soft-failing completion writes nothing and warns again ...
    assert enrich_main([*completion, "--soft-fail"]) == 0
    assert "complete the enrichment with" in capsys.readouterr().err
    assert (codes.read_bytes(), dataset_json.read_bytes()) == before
    # ... and a strict one fails, as does a first strict run.
    for argv in (
        completion,
        [*completion[:1], "--athena-csv", str(vocabulary), *completion[1:]],
    ):
        with pytest.raises(SystemExit) as exc:
            enrich_main([*argv, "--strict"])
        assert exc.value.code == 1
        assert (codes.read_bytes(), dataset_json.read_bytes()) == before


HIERARCHY_ONLY = {
    "schema": "sumeds-rules/0.1",
    "hierarchy": [
        {
            "id": "paths",
            "pattern": r"^(?P<prefix>DX//)(?P<path>.+)$",
            "group": "path",
            "separator": "|",
        }
    ],
}


def test_packs_resolve_layouts_and_parent_references(
    packs: Path, tmp_path: Path, capsys
) -> None:
    frame = pl.DataFrame(
        {
            "code": ["ICD10CM//I50.23", "DX//chf", "DX//chf|acute", "LOINC/2160-0"],
            "parent_codes": [
                None,
                ["ICD10CM/I50.23", "ICD10CM/A04.72"],
                ["ICD10CM/I50.23"],
                ["LOINC/LP2-9"],
            ],
        }
    )
    rows = _enrich(frame, packs, HIERARCHY_ONLY)
    # A VOCABULARY//CODE layout validated by the pack, without itself as parent.
    layout = rows["ICD10CM//I50.23"]
    assert layout["vocabulary_id"] == "ICD10CM" and layout["concept_code"] == "I50.23"
    assert layout["description"].startswith("Acute on chronic")
    assert layout["parent_codes"] == ["ICD10CM//I50.2", "ICD10CM//I50"]
    # The valid parent reference first by vocabulary and code identifies the code,
    # whatever the parent order; every reference is named and its ancestors
    # follow, before same-table parents.
    chf = rows["DX//chf"]
    assert chf["concept_code"] == "A04.72"
    reversed_parents = frame.with_columns(pl.col("parent_codes").list.reverse())
    reversed_rows = _enrich(reversed_parents, packs, HIERARCHY_ONLY)
    assert reversed_rows["DX//chf"]["concept_code"] == "A04.72"
    # The matched reference's ancestors come first.
    assert chf["parent_codes"] == [
        "ICD10CM/I50.23",
        "ICD10CM/A04.72",
        "ICD10CM//A04.7",
        "ICD10CM//A04",
        "ICD10CM//I50.2",
        "ICD10CM//I50",
    ]
    chf_names = _names(chf["parent_names"])
    assert chf_names is not None
    assert chf_names["ICD10CM/I50.23"] == (
        "Acute on chronic systolic (congestive) heart failure"
    )
    assert chf_names["ICD10CM/A04.72"] == (
        "Enterocolitis due to C. difficile, not specified as recurrent"
    )
    assert set(chf_names) == set(chf["parent_codes"])  # every entry is named
    assert rows["DX//chf|acute"]["parent_codes"][-1] == "DX//chf"
    # A LOINC Part reference is not a term of the pack, so it stays unnamed
    # unless the LOINC hierarchy adds it.
    loinc = rows["LOINC/2160-0"]
    assert loinc["concept_code"] == "2160-0"
    assert loinc["parent_codes"] == ["LOINC/LP2-9"]
    assert _names(loinc["parent_names"]) == {}
    parts = _enrich(frame, packs, HIERARCHY_ONLY, loinc_hierarchy=True)
    assert parts["LOINC/2160-0"]["parent_codes"] == [
        "LOINC/LP2-9",
        "LOINC//LP3-7",
        "LOINC//LP1-1",
        "LOINC//LP4-5",
    ]
    assert _names(parts["LOINC/2160-0"]["parent_names"])["LOINC/LP2-9"] == "Chemistry"

    # The matched reference is the one excluded, wherever it is in the list.
    excluded = _enrich(frame, packs, HIERARCHY_ONLY, exclude_self_parent_code=True)
    assert excluded["DX//chf"]["parent_codes"][:2] == [
        "ICD10CM/I50.23",
        "ICD10CM//A04.7",
    ]

    source = tmp_path / "codes.parquet"
    frame.write_parquet(source)
    enrich_file(
        source,
        tmp_path / "out.parquet",
        EnrichmentConfig(rules=HIERARCHY_ONLY, ontology_source=str(packs)),
        verbose=True,
    )
    out = capsys.readouterr().out
    # Three distinct references; the LOINC Part is not a term of the pack.
    assert "Existing parent references: 2 of 3 found (Athena 0, pack 2)" in out
    assert "parent reference (unique codes): 4 validated (Athena 0, pack 4)" in out


def test_packs_keep_in_dataset_parents(packs: Path, tmp_path: Path, capsys) -> None:
    # Unit siblings whose stem is an in-dataset parent (rvandewater/alignEHR#47).
    frame = pl.DataFrame(
        {
            "code": ["ICD10CM/I50.23", "ICD10CM/I50.23//x", "DX//chf", "DX//chf//y"],
            "parent_codes": [
                None,
                ["ICD10CM/I50.23"],
                ["ICD10CM/A04.72"],
                ["DX//chf", "ICD10CM/A04.72"],
            ],
        }
    )
    rows = _enrich(frame, packs, HIERARCHY_ONLY, exclude_self_parent_code=True)
    # Another code of the table never identifies the code, so it is not dropped as
    # the code's own reference; the pack still names it and adds its ancestors.
    sibling = rows["ICD10CM/I50.23//x"]
    assert sibling["concept_code"] is None
    assert sibling["parent_codes"] == [
        "ICD10CM/I50.23",
        "ICD10CM//I50.2",
        "ICD10CM//I50",
    ]
    assert _names(sibling["parent_names"])["ICD10CM/I50.23"].startswith("Acute")
    stem = rows["DX//chf//y"]
    assert stem["concept_code"] == "A04.72"
    assert stem["parent_codes"] == ["DX//chf", "ICD10CM//A04.7", "ICD10CM//A04"]

    source = tmp_path / "codes.parquet"
    frame.write_parquet(source)
    enrich_file(
        source,
        tmp_path / "out.parquet",
        EnrichmentConfig(rules=HIERARCHY_ONLY, ontology_source=str(packs)),
        verbose=True,
    )
    out = capsys.readouterr().out
    assert "Existing parent references: 2 of 2 found (Athena 0, pack 2)" in out
    assert "In-dataset parents:         1 kept, not vocabulary references" in out


def test_loinc_hierarchy_needs_rules_and_packs(
    athena_icd: Path, tmp_path: Path, capsys
) -> None:
    with pytest.raises(ValueError, match="loinc_hierarchy needs"):
        EnrichmentConfig(csv_dir=athena_icd, loinc_hierarchy=True)
    with pytest.raises(ValueError, match="loinc_hierarchy needs"):
        EnrichmentConfig(
            rules=LAB_RULES, csv_dir=athena_icd, packs=False, loinc_hierarchy=True
        )
    source = tmp_path / "codes.parquet"
    pl.DataFrame({"code": ["LAB//100//mg/dL"]}).write_parquet(source)
    with pytest.raises(SystemExit):
        enrich_main(
            [
                str(source),
                "-o",
                str(tmp_path / "out.parquet"),
                "--athena-csv",
                str(athena_icd),
                "--loinc-hierarchy",
            ]
        )
    assert "loinc_hierarchy needs" in capsys.readouterr().err


def test_prefetch_fills_the_cache_for_offline_runs(
    packs: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    from sumeds import ontology

    remote = _FakeRemote(packs)
    monkeypatch.setattr(sumeds.ontology._OPENER, "open", remote)
    monkeypatch.setattr(
        ontology, "DEFAULT_INDEX_SHA256", _sha((packs / "index.json").read_bytes())
    )

    def requested() -> list[str]:
        paths = sorted(url.split("/ontologies/", 1)[1] for url in remote.requests)
        remote.requests.clear()
        return paths

    # On a machine with internet access: every file of the release, once.
    assert enrich_main(["--prefetch"]) == 0
    everything = sorted(
        path.relative_to(packs).as_posix()
        for path in packs.rglob("*")
        if path.is_file()
    )
    assert requested() == everything
    out = capsys.readouterr().out
    assert (
        f"Prefetched rvandewater/sumeds-ontologies@v0.2.0, index sha256 pinned: "
        f"{len(everything) - 5} pack, hierarchy and crosswalk files, "
        f"{len(everything) - 5} downloaded"
    ) in out  # besides the index and the four manifests

    # Offline, every vocabulary, the LOINC hierarchy and the crosswalks are served from
    # the cache without a single request.
    frame = pl.DataFrame(
        {
            "code": [
                "DIAGNOSIS//ICD//10//I5023",
                "ICD10_PCS//0DTJ4ZZ",
                "LAB//100//mg/dL",
                "OTHER//LOINC//8867-4",
            ],
            "parent_codes": [None, None, None, ["LOINC/8867-4"]],
        }
    )
    rules = {**ICD_RULES, "crosswalk": LAB_RULES["crosswalk"]}
    config = EnrichmentConfig(rules=rules, offline=True, loinc_hierarchy=True)
    rows = {
        row["code"]: row
        for row in enrich_metadata(frame.lazy(), config).collect().to_dicts()
    }
    assert rows["DIAGNOSIS//ICD//10//I5023"]["concept_code"] == "I50.23"
    assert rows["ICD10_PCS//0DTJ4ZZ"]["vocabulary_id"] == "ICD10PCS"
    assert "LOINC//LP1-1" in rows["LAB//100//mg/dL"]["parent_codes"]
    assert rows["OTHER//LOINC//8867-4"]["description"] == "Heart rate"
    assert requested() == []

    # Prefetching again downloads nothing, and the pinned release needs no request.
    assert enrich_main(["--prefetch"]) == 0
    assert requested() == []
    assert ", 0 downloaded (0 bytes)" in capsys.readouterr().out
    # --offline only checks that the cache is complete.
    assert enrich_main(["--prefetch", "--offline"]) == 0


def test_prefetch_checks_the_rules_and_its_arguments(
    packs: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    rules = tmp_path / "rules.yaml"
    rules.write_text(
        "schema: sumeds-rules/0.1\n"
        "ontology:\n"
        "  - {id: snomed, pattern: '^SNOMED//(?P<code>.+)$', vocabulary: SNOMED}\n"
    )
    # A local source is only checked.
    argv = ["--prefetch", "--ontology-source", str(packs)]
    assert enrich_main(argv) == 0
    assert "a local source needs no cache" in capsys.readouterr().out
    with pytest.raises(SystemExit) as exc:
        enrich_main([*argv, "--rules", str(rules)])
    assert exc.value.code == 1
    assert "validates against the SNOMED pack" in capsys.readouterr().err

    rules.write_text(
        "schema: sumeds-rules/0.1\n"
        "crosswalk:\n"
        "  - {id: x, pattern: '^X//(?P<key>.+)$', table: demo/missing,"
        " key_column: k, code_column: c, vocabulary: LOINC}\n"
    )
    with pytest.raises(SystemExit) as exc:
        enrich_main([*argv, "--rules", str(rules)])
    assert "no crosswalk table 'demo/missing'" in capsys.readouterr().err

    for extra, message in [
        (["codes.parquet"], "--prefetch takes no table"),
        (["--athena-csv", str(tmp_path)], "Athena needs no prefetch"),
        ([], None),
    ]:
        if message is None:
            with pytest.raises(SystemExit) as exc:
                enrich_main(["--rules", str(rules)])  # neither --prefetch nor input
            assert "the following arguments are required: input" in (
                capsys.readouterr().err
            )
            continue
        with pytest.raises(SystemExit) as exc:
            enrich_main([*argv, *extra])
        assert exc.value.code == 2
        assert message in capsys.readouterr().err


def test_an_address_that_did_not_answer_is_tried_last(monkeypatch):
    """A pack host's address that refuses or drops connections costs one wait, not one per file."""

    import socket

    from sumeds import ontology

    live = socket.create_server(("127.0.0.1", 0))
    live_port = live.getsockname()[1]
    dead = socket.create_server(("127.0.0.1", 0))
    dead_port = dead.getsockname()[1]
    dead.close()  # nothing listens there now: connecting is refused
    infos = [
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", dead_port)),
        (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", live_port)),
    ]
    tried = []
    real_socket = socket.socket

    class Recording(real_socket):
        def connect(self, address):
            tried.append(address[1])
            return super().connect(address)

    monkeypatch.setattr(
        ontology.socket, "getaddrinfo", lambda *args, **kwargs: list(infos)
    )
    monkeypatch.setattr(ontology.socket, "socket", Recording)
    monkeypatch.setattr(ontology, "_UNREACHABLE", set())
    with live:
        with pytest.warns(UserWarning, match="did not accept a connection"):
            ontology._connect(("packs.example", 443), timeout=5).close()
        ontology._connect(("packs.example", 443), timeout=5).close()
    assert tried == [dead_port, live_port, live_port]
