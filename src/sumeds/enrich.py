"""Athena and public-ontology enrichment for MEDS metadata and suMEDS summaries."""

from __future__ import annotations

import csv
import gzip
import io
import json
import logging
import os
import re
import subprocess
import urllib.parse
import urllib.request
import warnings
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from typing import Any, Collection, Mapping, Sequence
from uuid import uuid4

import meds
import polars as pl
from tqdm.auto import tqdm

from .config import EnrichmentConfig
from .io import MAP_DTYPE, output_format, scan_table, sink_table
from .ontology import (
    DEFAULT_REF,
    CrosswalkRule,
    OntologyPackError,
    OntologyPacks,
    PackEntry,
    default_cache_dir,
    describe_source,
    registered_rules,
    resolve_source,
    source_cache_dir,
)

logger = logging.getLogger(__name__)

#: Top-level ``metadata/dataset.json`` key in which enriching a MEDS dataset's
#: ``codes.parquet`` records how it was enriched.
DATASET_RECORD_KEY = "sumeds_enrichment"

_RELATIONSHIPS = {
    "parent_codes": "parent",
    "child_codes": "child",
    "sibling_codes": "sibling",
}
#: Output columns mapping the entries of a relationship list to their names: the
#: official name of every vocabulary code enrichment adds (LOINC requires a LOINC
#: code or Part number to travel with its name). Entries with no known name are
#: left out. Each is a :data:`~sumeds.io.MAP_DTYPE` column, keyed by the entry as
#: it is spelled in the list, so the names do not depend on the list order.
_NAMES = {
    "parent_codes": "parent_names",
    "child_codes": "child_names",
    "sibling_codes": "sibling_names",
}
_FIELDS = {
    "description": pl.String,
    **{name: pl.List(pl.String) for name in _RELATIONSHIPS},
    "vocabulary_id": pl.String,
    "concept_id": pl.Int64,
    "concept_code": pl.String,
    "domain_id": pl.String,
    "standard_concept": pl.String,
}
_MATCH_RANK = "_athena_match_rank"
#: Record field naming a code's existing parent references (``VOCABULARY//CODE``)
#: that enrichment looked up, for ``parent_names`` only; the references themselves
#: stay where they are in ``parent_codes``.
_REFERENCE_NAMES = "reference_names"
_INTERNAL = {
    f"_athena_{name}" for name in (*_FIELDS, *_NAMES.values(), _REFERENCE_NAMES)
} | {_MATCH_RANK}
#: Existing parent references are looked up in the same Athena batch as the codes;
#: their lookup targets start with a tab, which no MEDS code contains.
_REFERENCE_TARGET = "\t"
_MATCH_SCHEMA = {
    "_target_code": pl.String,
    "_rank": pl.UInt8,
    **{name: dtype for name, dtype in _FIELDS.items() if name not in _RELATIONSHIPS},
    "_relationship": pl.String,
    "_related_vocabulary_id": pl.String,
    "_related_concept_code": pl.String,
    "_related_concept_name": pl.String,
}
_MATCH_KEYS = tuple(_MATCH_SCHEMA)[:-4]
_CANDIDATE_SCHEMA = {
    "_target_code": pl.String,
    "vocabulary_id": pl.String,
    "concept_code": pl.String,
    "_rank": pl.UInt8,
}
_ENRICHMENT_SCHEMA = {
    "code": pl.String,
    _MATCH_RANK: pl.UInt8,
    **{f"_athena_{name}": dtype for name, dtype in _FIELDS.items()},
    **{f"_athena_{name}": MAP_DTYPE for name in (*_NAMES.values(), _REFERENCE_NAMES)},
}
# Heuristic candidate ranks: VOCAB//CODE, VOCAB//VERSION//CODE, parent reference.
_PARENT_REFERENCE_RANK = 2
#: Vocabularies whose hierarchy is code truncation (I50.23 -> I50.2 -> I50). OMOP
#: keeps it only as "Is a" relationships, not in CONCEPT_ANCESTOR, so Athena
#: enrichment adds the valid shorter codes of the same vocabulary as parents.
_TRUNCATION_VOCABULARIES = frozenset({"ICD9CM", "ICD9Proc", "ICD10CM", "ICD10PCS"})


def enrich_metadata(frame: pl.LazyFrame, config: EnrichmentConfig) -> pl.LazyFrame:
    """Fill scalar metadata and merge configured hierarchy fields.

    Codes are resolved by the configured rules first (ontology, then crosswalk
    rules, in file order), then as ``VOCABULARY//CODE//...`` or ``VOCABULARY/CODE``.
    For an ambiguous three-part code, the third component is tried only when the
    second has no valid match, supporting ``VOCABULARY//VERSION//CODE``. The
    existing ``VOCABULARY/CODE`` parent references are the final fallback, whatever
    their order: the valid one first by vocabulary and code (packs) or with the
    lowest concept_id (Athena) is used. Every existing parent reference is also
    looked up: it gets its name in ``parent_names`` and its ancestors are added as
    parents.
    """

    return _enrich(frame, config)


def _enrich(
    frame: pl.LazyFrame,
    config: EnrichmentConfig,
    stats: dict[str, Any] | None = None,
    dataset_codes: Collection[str] = (),
    *,
    allow_partial: bool = False,
) -> pl.LazyFrame:
    """Enrich ``frame``; ``dataset_codes`` adds the dataset's codes it lacks.

    A parent that is a code of the dataset (``frame`` or ``dataset_codes``) is an
    in-dataset parent, see :func:`_dataset_codes`. With ``allow_partial`` and an Athena
    source, packs that cannot be read are left out: the codes are enriched from Athena
    and the rules alone, and ``stats["failed"]`` maps ``"packs"`` to the error.
    """

    schema = frame.collect_schema()
    if "code" not in schema:
        raise ValueError("metadata to enrich must contain a 'code' column")
    collisions = set(schema.names()) & _INTERNAL
    if collisions:
        raise ValueError(
            f"metadata uses reserved enrichment columns: {sorted(collisions)}"
        )

    released = (
        frame.filter(~pl.col("is_masked"))
        if schema.get("is_masked") == pl.Boolean
        else frame
    )
    stats = {} if stats is None else stats
    dataset = _dataset_codes(frame, dataset_codes)
    if config.rules is None:
        enrichment = _athena_enrichment(released, config, stats, dataset)
        parent_rank = _PARENT_REFERENCE_RANK
    else:
        try:
            enrichment, parent_rank = _rule_enrichment(released, config, stats, dataset)
        except OntologyPackError as error:
            athena = config.csv_dir is not None or config.postgres is not None
            if not (allow_partial and athena and config.packs):
                raise
            # A local vocabulary may be gone by the time the packs can be reached
            # (an ETL deletes its intermediates), so it is applied now; the packs
            # can be added to the result later, see enrich_file.
            local = replace(config, packs=False, loinc_hierarchy=False)
            enrichment, parent_rank = _rule_enrichment(released, local, stats, dataset)
            stats["failed"] = {"packs": error}
    joined = frame.join(enrichment, on="code", how="left", maintain_order="left")

    expressions = []
    for name, dtype in _FIELDS.items():
        incoming = pl.col(f"_athena_{name}").cast(dtype, strict=False)
        if name in _RELATIONSHIPS:
            if not getattr(config, name):
                continue
            if name not in schema:
                expressions.append(incoming.alias(name))
                continue
            existing = pl.col(name)
            if schema[name] == pl.String:
                existing = existing.str.split("|")
            existing = existing.cast(dtype, strict=False)
            expressions.append(existing.alias(f"_existing_{name}"))
            present = existing.is_not_null() | incoming.is_not_null()
            if name == "parent_codes":
                if config.exclude_self_parent_code:
                    # Drop the parent reference the code was matched by.
                    matched = pl.concat_str(
                        "_athena_vocabulary_id", "_athena_concept_code", separator="//"
                    )
                    remaining = _without_reference(existing, matched, dataset)
                    matched_by_parent = pl.col(_MATCH_RANK) == parent_rank
                    present = (
                        pl.when(matched_by_parent)
                        .then((remaining.list.len() > 0) | incoming.is_not_null())
                        .otherwise(present)
                    )
                    existing = (
                        pl.when(matched_by_parent).then(remaining).otherwise(existing)
                    )
            merged = _append_new(existing, incoming, dtype, name == "parent_codes")
            expressions.append(
                pl.when(present).then(merged).otherwise(None).alias(name)
            )
        elif name not in schema:
            expressions.append(incoming.alias(name))
        else:
            expressions.append(
                pl.coalesce(pl.col(name).cast(dtype, strict=False), incoming).alias(
                    name
                )
            )
    joined = joined.with_columns(expressions)

    names = []
    for name, label in _NAMES.items():
        if not getattr(config, name):
            continue
        inputs = {
            "codes": pl.col(name),
            "incoming_names": pl.col(f"_athena_{label}"),
        }
        if name == "parent_codes":
            inputs["reference_names"] = pl.col(f"_athena_{_REFERENCE_NAMES}")
        if label in schema:
            # Passed as read: a map, a JSON object (CSV), or an older aligned list.
            inputs["existing_names"] = pl.col(label)
            if name in schema:
                inputs["existing_codes"] = pl.col(f"_existing_{name}")
        names.append(
            pl.struct(**inputs)
            .map_elements(_list_names, return_dtype=MAP_DTYPE)
            .alias(label)
        )
    temporary = [f"_existing_{name}" for name in _RELATIONSHIPS if name in schema]
    return (
        joined.with_columns(names)
        .drop(*sorted(_INTERNAL))
        .drop(temporary, strict=False)
    )


#: Names of the entries of a relationship list: entry, as spelled in the list -> name.
Names = dict[str, str]


def _name_map(value: Any, codes: Sequence[str | None] | None = None) -> Names:
    """A names value as entry -> name, leaving out unknown names.

    ``value`` is a dict (a Polars 2 map), map entries (``[{"key": ..., "value":
    ...}]``: a Polars 1 map, or JSON input), or a JSON object (CSV input). The
    aligned names lists of earlier suMEDS versions, also as JSON arrays, are read
    too: they name ``codes`` entry by entry.
    """

    if isinstance(value, str):
        value = json.loads(value)
    if not value:
        return {}
    if isinstance(value, dict):
        return {key: name for key, name in value.items() if name is not None}
    if all(isinstance(entry, dict) for entry in value):
        return {
            entry["key"]: entry["value"]
            for entry in value
            if entry.get("key") is not None and entry.get("value") is not None
        }
    return {
        code: name
        for code, name in zip(codes or (), value)
        if code is not None and name is not None
    }


def _map_entries(names: Names) -> list[dict[str, str]]:
    """``names`` as map entries, from which Polars builds a
    :data:`~sumeds.io.MAP_DTYPE` value on every version."""

    return [{"key": key, "value": name} for key, name in names.items()]


def _list_names(row: dict[str, Any]) -> list[dict[str, str]] | None:
    """Names of the merged list's entries: existing names, added codes, references.

    ``VOCABULARY/CODE`` and ``VOCABULARY//CODE`` share a name; each entry is keyed
    as the list spells it.
    """

    codes = row["codes"]
    if codes is None:
        return None
    known: Names = {}
    for names in (
        _name_map(row.get("existing_names"), row.get("existing_codes")),
        _name_map(row["incoming_names"]),
        _name_map(row.get("reference_names")),
    ):
        for code, name in names.items():
            known.setdefault(_reference_key(code), name)
    return _map_entries(
        {
            code: known[_reference_key(code)]
            for code in codes
            if code is not None and _reference_key(code) in known
        }
    )


def _reference_key(value: str) -> str:
    """``VOCABULARY/CODE`` and ``VOCABULARY//CODE`` name the same entry."""

    return value.replace("/", "//", 1) if value.count("/") == 1 else value


def _append_new(
    existing: pl.Expr, incoming: pl.Expr, dtype: pl.DataType, references: bool
) -> pl.Expr:
    """Keep ``existing`` verbatim and append the ``incoming`` entries it lacks.

    Enrichment never removes, reorders, or rewrites existing entries. For parent
    references, ``VOCABULARY/CODE`` and ``VOCABULARY//CODE`` count as the same
    entry when deciding what is new, but the existing spelling is kept.
    """

    def key(element: pl.Expr) -> pl.Expr:
        if not references:
            return element
        return (
            pl.when(element.str.count_matches("/") == 1)
            .then(element.str.replace("/", "//", literal=True))
            .otherwise(element)
        )

    def tagged(values: pl.Expr, is_existing: bool) -> pl.Expr:
        return pl.coalesce(values, pl.lit([], dtype=dtype)).list.eval(
            pl.struct(
                value=pl.element(),
                key=key(pl.element()),
                existing=pl.lit(is_existing),
            )
        )

    entry = pl.element().struct
    return pl.concat_list(tagged(existing, True), tagged(incoming, False)).list.eval(
        pl.element()
        .filter(entry.field("existing") | entry.field("key").is_first_distinct())
        .struct.field("value")
    )


def _without_reference(
    parents: pl.Expr, reference: pl.Expr, dataset: frozenset[str] = frozenset()
) -> pl.Expr:
    """The non-null ``parents`` other than those naming ``reference``, in order.

    ``reference`` is ``VOCABULARY//CODE``; a parent names it when its vocabulary and
    code components match, in either spelling. A parent in ``dataset`` (an
    in-dataset parent) is another code, so it is always kept. ``list.eval`` cannot
    see other columns, so ``reference`` travels inside the list as a marked last
    element.
    """

    def tagged(values: pl.Expr, is_reference: bool) -> pl.Expr:
        return values.list.eval(
            pl.struct(
                value=pl.element(),
                key=_components(pl.element()).list.head(2).list.join("//"),
                reference=pl.lit(is_reference),
            )
        )

    entry = pl.element().struct
    target = entry.field("key").filter(entry.field("reference")).first()
    kept = entry.field("key") != target
    if dataset:
        kept = kept | entry.field("value").is_in(_literal_set(dataset))
    return pl.concat_list(
        tagged(parents.list.drop_nulls(), False),
        tagged(pl.concat_list(reference), True),
    ).list.eval(
        pl.element().filter(~entry.field("reference") & kept).struct.field("value")
    )


def _literal_set(values: Collection[str]) -> pl.Expr:
    """``values`` as one list literal, for ``is_in``."""

    return pl.lit(pl.Series(sorted(values), dtype=pl.String).implode())


def _dataset_codes(frame: pl.LazyFrame, extra: Collection[str] = ()) -> frozenset[str]:
    """The codes of the dataset: those of ``frame``, plus ``extra``.

    A ``parent_codes`` entry that is one of them, other than the code itself, is an
    in-dataset parent (``LAB//50912`` for ``LAB//50912//mg/dL``, or a parent that a
    hierarchy rule added). It names another code of the same table, not a concept of
    a vocabulary: it is never taken for the code's own vocabulary match, never
    dropped as its self-reference, and is reported apart from the vocabulary
    references. Only tables with ``parent_codes`` need them.
    """

    if "parent_codes" not in frame.collect_schema():
        return frozenset(extra)
    codes = (
        frame.select(pl.col("code").cast(pl.String))
        .unique()
        .drop_nulls()
        .collect(engine="streaming")
        .get_column("code")
    )
    return frozenset(codes) | frozenset(extra)


def enrich_file(
    input_path: str | Path,
    output_path: str | Path,
    config: EnrichmentConfig,
    *,
    verbose: bool = False,
    allow_partial: bool = False,
    retry: str | None = None,
    outcome: dict[str, Any] | None = None,
) -> Path:
    """Atomically enrich a standalone table, optionally reporting coverage.

    ``output_path`` may be ``input_path``: the enriched table is written to a staged
    file first and replaces the input only once it is complete, so a failed
    enrichment leaves the input as it was. Enriching in place adds to what is there
    and never removes it, so it can be repeated: a run that would leave the table as
    it is does not rewrite it.

    When ``output_path`` is a MEDS ``codes.parquet`` with a ``dataset.json`` beside it
    (``metadata/`` of a MEDS dataset), the enrichment is recorded in that file under
    :data:`DATASET_RECORD_KEY`, replacing an earlier record, see :func:`_record`.
    Both files are replaced atomically, ``codes.parquet`` first: if writing the record
    fails, the table holds the newer enrichment, and running the same command again
    leaves it as it is and writes the record. Neither file is rewritten when neither
    the table nor the record's status, sources, rules and options change, so
    re-running a complete enrichment, or a completion whose packs still cannot be
    read, leaves both files byte for byte as they were.

    With ``allow_partial`` and an Athena source, ontology packs that cannot be read
    (no network, an empty ``offline`` cache) do not fail the enrichment: the codes
    are enriched from Athena and the rules, and the record's ``status`` is
    ``partial``, its ``sources`` say why the packs failed (naming no local path, see
    :func:`record_redactions`), and ``retry`` (by default
    ``suMEDS-enrich <MEDS_ROOT>``) completes it. That command, run once the packs
    can be read, adds the packs to the enriched table without the Athena source.
    ``outcome``, if given, is filled with the ``status``, the ``failed`` sources (name
    to error, with its paths, for a warning on the console) and whether
    ``codes_written`` and ``record_written``.
    """

    input_path = Path(input_path).expanduser().resolve()
    output_path = Path(output_path).expanduser().resolve()
    format_ = output_format(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    staged = output_path.with_name(
        f".{output_path.name}.{uuid4().hex}.tmp{output_path.suffix}"
    )
    dataset = _dataset_metadata_beside(output_path)
    in_place = input_path == output_path
    measure = verbose or dataset is not None
    stats: dict[str, Any] = {}
    with tqdm(
        total=4,
        desc="Preparing enrichment",
        unit="stage",
        dynamic_ncols=True,
        disable=not verbose,
    ) as progress:
        try:
            source = scan_table(input_path)
            progress.set_description("Reading input")
            progress.update()
            progress.set_description(
                "Matching rules" if config.rules is not None else "Querying Athena"
            )
            enriched = _enrich(source, config, stats, allow_partial=allow_partial)
            progress.update()
            progress.set_description("Writing output")
            sink_table(enriched, staged, format_)
            progress.update()
            if measure:
                # Measured before the replace, which in place overwrites the input.
                progress.set_description("Calculating coverage")
                coverage = (
                    _coverage(source, links=verbose),
                    _coverage(scan_table(staged), links=verbose),
                )
            # Code metadata is small: compared whole, as read back from both files.
            changed = not in_place or not scan_table(input_path).collect().equals(
                scan_table(staged).collect()
            )
            if changed:
                staged.replace(output_path)
            progress.update()
        finally:
            staged.unlink(missing_ok=True)
    errors = stats.get("failed", {})
    status = "partial" if errors else "complete"
    record_written = False
    if dataset is not None:
        redact = record_redactions(
            output_path,
            input_path=input_path,
            athena_csv=config.csv_dir,
            athena_postgres=config.postgres,
            ontology_source=config.ontology_source,
            ontology_ref=config.ontology_ref,
        )
        earlier = dataset.metadata.get(DATASET_RECORD_KEY)
        record = _record(
            config,
            coverage,
            {name: short_error(error, redact=redact) for name, error in errors.items()},
            earlier if in_place and isinstance(earlier, dict) else None,
            retry,
        )
        status = record["status"]
        if changed or _record_state(record) != _record_state(earlier):
            _write_dataset_metadata(dataset, record, redact)
            record_written = True
    if outcome is not None:
        outcome.update(
            status=status,
            # For the console, which may name local paths.
            failed={name: short_error(error) for name, error in errors.items()},
            codes_written=changed,
            record_written=record_written,
        )
    if verbose:
        _print_enrichment_report(coverage, stats)
    return output_path


def _sources(config: EnrichmentConfig) -> list[str]:
    """The sources an enrichment uses, as its record names them.

    ``athena`` is the Athena download, OMOP vocabulary or PostgreSQL database
    (a local vocabulary), ``rules`` the rules file and ``packs`` the ontology packs
    and crosswalk tables the rules read.
    """

    names = []
    if config.csv_dir is not None or config.postgres is not None:
        names.append("athena")
    if config.rules is not None:
        names.append("rules")
        if config.packs:
            names.append("packs")
    return names


def _record(
    config: EnrichmentConfig,
    coverage: tuple[dict[str, int], dict[str, int]],
    failed: Mapping[str, str],
    earlier: dict[str, Any] | None,
    retry: str | None,
) -> dict[str, Any]:
    """The :data:`DATASET_RECORD_KEY` record of an enrichment that wrote the table.

    ``sources`` gives each source's ``status``: ``applied``, or ``failed`` with its
    ``error``. The sources an ``earlier`` record of the same table lists, and this run
    does not use, keep their status: completing a partial enrichment without its
    Athena source keeps Athena applied. ``status`` is ``complete`` when every source is
    applied, else ``partial``, with the ``retry`` command that completes it. A record
    that completes partial ones keeps them, oldest first, in ``history``.
    """

    sources: dict[str, dict[str, str]] = {}
    if earlier is not None and isinstance(earlier.get("sources"), dict):
        sources.update(
            (name, entry)
            for name, entry in earlier["sources"].items()
            if isinstance(entry, dict)
        )
    for name in _sources(config):
        sources[name] = (
            {"status": "failed", "error": failed[name]}
            if name in failed
            else {"status": "applied"}
        )
    complete = all(entry.get("status") == "applied" for entry in sources.values())
    fields = _provenance(config)
    fields["athena"] = sources.get("athena", {}).get("status") == "applied"
    record: dict[str, Any] = {
        "enriched": True,
        "status": "complete" if complete else "partial",
        **fields,
        "sources": sources,
        "enriched_at": _now(),
        "coverage": {
            "codes": coverage[1]["rows"],
            "described": [row["description"] for row in coverage],
            "with_parent_codes": [row["parent_codes"] for row in coverage],
        },
    }
    if not complete:
        record["retry"] = retry or "suMEDS-enrich <MEDS_ROOT>"
    if earlier is not None and earlier.get("status") == "partial":
        history = earlier.get("history")
        record["history"] = [
            *(history if isinstance(history, list) else ()),
            {key: value for key, value in earlier.items() if key != "history"},
        ]
    return record


def _record_state(record: Any) -> Any:
    """What a record says about the table, without its times and coverage."""

    if not isinstance(record, dict):
        return None
    sources = record.get("sources")
    return (
        record.get("status"),
        {
            name: entry.get("status")
            for name, entry in (sources if isinstance(sources, dict) else {}).items()
            if isinstance(entry, dict)
        },
        *(record.get(key) for key in ("rules", "rules_sha256", "ontology_source")),
        record.get("options"),
    )


def record_redactions(
    codes_path: str | Path | None = None,
    *,
    input_path: str | Path | None = None,
    athena_csv: str | Path | None = None,
    athena_postgres: str | None = None,
    rules: str | Path | None = None,
    ontology_source: str | None = None,
    ontology_ref: str = DEFAULT_REF,
) -> dict[str, str]:
    """The local paths a record must not hold, each mapped to its placeholder.

    ``dataset.json`` travels with a dataset, so errors written to it name none of: the
    home directory (``<HOME>``), the ontology pack cache (``<CACHE_DIR>``), the MEDS
    root of ``codes_path`` (``<MEDS_ROOT>``), an ``input_path`` outside it
    (``<CODES_FILE>``), the Athena download (``<ATHENA_DIR>``) or connection
    (``<CONNINFO>``), the ``rules`` file, given by path or registered name
    (``<RULES_FILE>``), and a local pack source (``<PACKS_DIR>``). Each path is mapped
    as given, absolute and resolved, as errors may quote any of them. The longest
    path wins, so an Athena download inside the dataset root is ``<ATHENA_DIR>``.
    """

    redact: dict[str, str] = {}

    def hide(value: str | Path | None, placeholder: str) -> None:
        if value is None:
            return
        try:
            path = Path(value).expanduser()
            forms = {str(value), str(path), str(path.absolute()), str(path.resolve())}
        except (OSError, RuntimeError):  # no home directory to expand ``~`` to
            return
        for form in forms:
            form = form.rstrip("/")
            # A bare name (a registered rules name) or the file system root is no path.
            if len(Path(form).parts) > 1:
                redact[form] = placeholder

    hide("~", "<HOME>")
    source = resolve_source(ontology_source, ontology_ref)
    try:
        hide(default_cache_dir(), "<CACHE_DIR>")
        # The source's own directory, whose name holds the source URL.
        hide(source_cache_dir(source), "<CACHE_DIR>")
    except RuntimeError:  # no home directory for the default cache
        pass
    root = None
    if codes_path is not None:
        root = Path(codes_path).expanduser().absolute().parent.parent
        hide(root, "<MEDS_ROOT>")
    if input_path is not None:
        table = Path(input_path).expanduser().absolute()
        if root is None or not table.is_relative_to(root):
            hide(table, "<CODES_FILE>")
    hide(athena_csv, "<ATHENA_DIR>")
    if athena_postgres:
        redact[athena_postgres] = "<CONNINFO>"
    if rules is not None:
        hide(_rules_file(rules), "<RULES_FILE>")
    if describe_source(source) == "local":
        parsed = urllib.parse.urlsplit(source)
        if parsed.scheme == "file":
            redact[source] = "<PACKS_DIR>"
            source = urllib.request.url2pathname(parsed.path)
        hide(source, "<PACKS_DIR>")
    return redact


def _rules_file(rules: str | Path) -> Path | None:
    """The file of ``rules``, a path or registered name, whether or not it exists."""

    entry = registered_rules().get(str(rules))
    if entry is None:
        return Path(rules)
    module, _, filename = entry.partition(":")
    try:
        return Path(str(files(module) / filename)) if module and filename else None
    except (ImportError, TypeError, ValueError):  # registered_rules_path says why
        return None


#: A URL, with what is not kept of it: user info, query and fragment. Punctuation that
#: ends a sentence or precedes a message (``index.json: <urlopen error ...>``) is kept.
_URL = re.compile(
    r"\b(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)(?:[^\s/?#@'\"<>]*@)?"
    r"(?P<location>[^\s?#'\"<>]*?)(?:[?#][^\s'\"<>]*?)?(?=[.,;:)\]]*(?:[\s'\"<>]|$))"
)


def _redact(text: str, redact: Mapping[str, str]) -> str:
    """``text`` with each ``redact`` path replaced, and URLs without credentials.

    A path is replaced where it is a whole path or the start of one, so ``/data/x``
    is in ``/data/x/CONCEPT.csv`` and ``'/data/x'``, but not in ``/data/xy``.
    """

    paths = sorted(filter(None, redact), key=len, reverse=True)
    if paths:
        # The longest path that matches at a position is replaced, in one pass.
        pattern = re.compile(
            r"(?<![\w.-])(?:" + "|".join(map(re.escape, paths)) + r")(?![\w-]|\.\w)"
        )
        text = pattern.sub(lambda match: redact[match.group()], text)
    return _URL.sub(lambda match: match["scheme"] + match["location"], text)


def _redacted(value: Any, redact: Mapping[str, str]) -> Any:
    """``value`` (a record) with :func:`_redact` applied to every string in it."""

    if isinstance(value, str):
        return _redact(value, redact)
    if isinstance(value, dict):
        return {key: _redacted(item, redact) for key, item in value.items()}
    if isinstance(value, list):
        return [_redacted(item, redact) for item in value]
    return value


#: Enrichment options recorded in ``dataset.json``, so that ``suMEDS-enrich <MEDS_ROOT>``
#: can enrich again with them. Paths (Athena, a local pack source) are never recorded.
RECORD_OPTIONS = (
    "parent_codes",
    "child_codes",
    "sibling_codes",
    "child_depth",
    "exclude_self_parent_code",
    "packs",
    "loinc_hierarchy",
)


def provenance(
    rules: str | None,
    rules_sha256: str | None,
    *,
    athena: bool,
    ontology_source: str | None,
    ontology_ref: str,
    options: dict[str, Any],
) -> dict[str, Any]:
    """The fields of a :data:`DATASET_RECORD_KEY` record that say how to enrich again.

    ``rules`` is the registered name or file name of the rules, ``athena`` whether an
    Athena download is used (its location is never recorded), and ``options`` holds
    every :data:`RECORD_OPTIONS` value. The pack source is named by
    :func:`~sumeds.ontology.describe_source` when rules use the packs.
    """

    return {
        "sumeds_version": version("sumeds"),
        "rules": rules,
        "rules_sha256": rules_sha256,
        "ontology_source": (
            describe_source(ontology_source, ontology_ref)
            if rules is not None and options["packs"]
            else None
        ),
        "athena": athena,
        "options": {name: options[name] for name in RECORD_OPTIONS},
    }


def _provenance(config: EnrichmentConfig) -> dict[str, Any]:
    rules = config.rules
    return provenance(
        None if rules is None else rules.name or "inline",
        None if rules is None else rules.sha256,
        athena=config.csv_dir is not None or config.postgres is not None,
        ontology_source=config.ontology_source,
        ontology_ref=config.ontology_ref,
        options={name: getattr(config, name) for name in RECORD_OPTIONS},
    )


def record_failure(
    codes_path: str | Path,
    fields: dict[str, Any],
    error: BaseException,
    retry: str,
    *,
    redact: Mapping[str, str] | None = None,
) -> bool:
    """Record a failed enrichment of a MEDS ``codes.parquet`` in the ``dataset.json`` beside it.

    The record has ``"enriched": false`` and ``"status": "failed"``, the
    :func:`provenance` ``fields`` to enrich again with, a short ``error`` (see
    :func:`short_error`), and the ``retry`` command. The record names none of the
    :func:`record_redactions` of ``codes_path``, nor the paths ``redact`` adds. A record
    of an earlier enrichment that succeeded, completely or partially, is kept, as
    ``codes.parquet`` still holds that enrichment. Returns whether a record was
    written.
    """

    codes_path = Path(codes_path).expanduser().resolve()
    dataset = _dataset_metadata_beside(codes_path)
    if dataset is None:
        return False
    earlier = dataset.metadata.get(DATASET_RECORD_KEY)
    if isinstance(earlier, dict) and earlier.get("enriched") is True:
        return False
    redact = {**record_redactions(codes_path), **(redact or {})}
    _write_dataset_metadata(
        dataset,
        {
            "enriched": False,
            "status": "failed",
            **fields,
            "attempted_at": _now(),
            "error": short_error(error, redact=redact),
            "retry": retry,
        },
        redact,
    )
    return True


def short_error(
    error: BaseException, *, redact: Mapping[str, str] | None = None
) -> str:
    """One line naming ``error``, for a record that must not hold table values.

    Messages of configuration, file, network and pack errors are kept, on one line,
    with each ``redact`` key (a local path, see :func:`record_redactions`) replaced by
    its value and URLs without user info, query or fragment. Other errors, such as
    Polars and Arrow errors, whose messages can quote values, are named by their type
    only.
    """

    name = type(error).__name__
    package = type(error).__module__.partition(".")[0]
    if not isinstance(error, (OSError, ValueError, OntologyPackError)) or package in {
        "polars",
        "pyarrow",
    }:
        return name
    # Redacted before it is shortened, which could cut a path in two.
    message = _redact(" ".join(str(error).split()), redact or {})
    text = f"{name}: {message}" if message else name
    return text if len(text) <= 300 else text[:297] + "..."


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class _DatasetMetadata:
    """A read, validated ``dataset.json`` and how it was laid out."""

    path: Path
    metadata: dict[str, Any]
    indent: int | None
    newline: bool


def _dataset_metadata_beside(codes_path: Path) -> _DatasetMetadata | None:
    """The ``dataset.json`` beside a MEDS ``codes.parquet``, read and validated.

    ``None`` for any other output, and, with a warning, for a ``dataset.json`` that is
    not valid MEDS dataset metadata, which is left as it is.
    """

    if codes_path.name != Path(meds.code_metadata_filepath).name:
        return None
    path = codes_path.with_name(Path(meds.dataset_metadata_filepath).name)
    if not path.is_file():
        return None
    try:
        text = path.read_text(encoding="utf-8")
        metadata = json.loads(text)
        if not isinstance(metadata, dict):
            raise ValueError("it is not a JSON object")
        meds.DatasetMetadataSchema.validate(metadata)
    except Exception as error:
        warnings.warn(
            f"not recording the enrichment in {path}: it is not valid MEDS dataset "
            f"metadata ({error})",
            UserWarning,
            stacklevel=3,
        )
        return None
    # Written back as it was laid out: compact as MEDS-Extract writes it, or indented.
    return _DatasetMetadata(
        path, metadata, 2 if "\n" in text.strip() else None, text.endswith("\n")
    )


def _write_dataset_metadata(
    dataset: _DatasetMetadata, record: dict[str, Any], redact: Mapping[str, str]
) -> None:
    """Atomically add or replace the record, keeping every other key in its place.

    Every string of the record is redacted (see :func:`_redact`): its errors, ``retry``,
    and what it keeps of earlier records (``history``, ``sources``), which suMEDS
    0.6.12 wrote with these paths.
    """

    metadata = {**dataset.metadata, DATASET_RECORD_KEY: _redacted(record, redact)}
    meds.DatasetMetadataSchema.validate(metadata)
    text = json.dumps(metadata, ensure_ascii=False, indent=dataset.indent)
    staged = dataset.path.with_name(f".{dataset.path.name}.{uuid4().hex}.tmp")
    try:
        staged.write_text(text + ("\n" if dataset.newline else ""), encoding="utf-8")
        os.replace(staged, dataset.path)
    finally:
        staged.unlink(missing_ok=True)


def _coverage(
    frame: pl.LazyFrame, *, links: bool = True, dataset_codes: Collection[str] = ()
) -> dict[str, int]:
    """Count rows, codes and filled fields; ``links`` also counts parent-code entries.

    A parent is a same-dataset parent when it is a code of ``frame`` or of
    ``dataset_codes`` (the codes of a summary's ``codes.parquet``, which the summary
    may not release), other than the code itself.
    """

    schema = frame.collect_schema()
    expressions = [
        pl.len().alias("rows"),
        pl.col("code").n_unique().alias("unique_codes"),
    ]
    for name in _FIELDS:
        expressions.append(
            (pl.col(name).is_not_null().sum() if name in schema else pl.lit(0)).alias(
                name
            )
        )
    expressions.append(
        (
            pl.col("code").filter(pl.col("concept_id").is_not_null()).n_unique()
            if "concept_id" in schema
            else pl.lit(0)
        ).alias("matched_codes")
    )
    coverage = {
        name: int(value or 0)
        for name, value in frame.select(expressions)
        .collect(engine="streaming")
        .row(0, named=True)
        .items()
    }
    coverage["dataset_parent_links"] = coverage["parent_links"] = 0
    coverage["named_parent_links"] = 0
    if links and "parent_codes" in schema:
        parents = pl.col("parent_codes")
        if schema["parent_codes"] == pl.String:
            parents = parents.str.split("|")
        data = frame.select(
            pl.col("code").cast(pl.String),
            parents.cast(pl.List(pl.String), strict=False),
            *(["parent_names"] if "parent_names" in schema else ()),
        ).collect(engine="streaming")
        codes = set(data["code"].drop_nulls()) | set(dataset_codes)
        lists = data["parent_codes"].to_list()
        coverage["parent_links"] = sum(
            parent is not None for values in lists for parent in values or ()
        )
        coverage["dataset_parent_links"] = sum(
            parent != code and parent in codes
            for code, values in zip(data["code"].to_list(), lists)
            for parent in values or ()
        )
        if "parent_names" in schema:
            coverage["named_parent_links"] = sum(
                len(_name_map(names, values))
                for values, names in zip(lists, data["parent_names"].to_list())
            )
    return coverage


def _print_enrichment_report(
    report: tuple[dict[str, int], dict[str, int]],
    stats: dict[str, Any] | None = None,
) -> None:
    before, after = report
    rows = after["rows"]
    matched_rows = after["concept_id"]
    print("\nEnrichment report")
    print(f"  Rows processed:             {rows:,}")
    print(f"  Unique codes:               {after['unique_codes']:,}")
    print(
        "  Athena matches added:      "
        f"{max(0, matched_rows - before['concept_id']):,} rows, "
        f"{max(0, after['matched_codes'] - before['matched_codes']):,} unique codes"
    )
    print(f"  Rows with concept ID:       {_coverage_value(matched_rows, rows)}")
    print(f"  Rows without Athena match:  {_coverage_value(rows - matched_rows, rows)}")
    print("  Metadata coverage (present before -> after):")
    labels = {
        "description": "Descriptions",
        "parent_codes": "Parent-code lists",
        "child_codes": "Child-code lists",
        "sibling_codes": "Sibling-code lists",
        "vocabulary_id": "Vocabulary IDs",
        "concept_id": "OMOP concept IDs",
        "concept_code": "Concept codes",
        "domain_id": "Domains",
        "standard_concept": "Standard-concept flags",
    }
    for name, label in labels.items():
        added = max(0, after[name] - before[name])
        print(
            f"    {label:<23} {before[name]:>10,} -> "
            f"{_coverage_value(after[name], rows):>18} (+{added:,} filled)"
        )
    print(
        "  Parent codes (all entries): "
        f"{before['parent_links']:,} -> {after['parent_links']:,} "
        f"({after['named_parent_links']:,} named)"
    )
    print(
        "  Same-dataset parent links:  "
        f"{before['dataset_parent_links']:,} -> {after['dataset_parent_links']:,}"
    )
    references = (stats or {}).get("references")
    if references and references["references"]:
        print(
            "  Existing parent references: "
            f"{references['resolved']:,} of {references['references']:,} found "
            f"(Athena {references['athena']:,}, pack {references['pack']:,})"
        )
    if references and references.get("dataset_parents"):
        print(
            "  In-dataset parents:         "
            f"{references['dataset_parents']:,} kept, not vocabulary references"
        )
    if not stats or "rules" not in stats:
        return
    if stats["rules"]:
        print("  Vocabulary rules (unique codes):")
    for rule in stats["rules"]:
        name = (
            f"{rule['id']} [{rule['kind']}, {rule['vocabulary']}, {rule['validate']}]"
        )
        if rule["skipped"]:
            print(
                f"    {name}: {rule['matched']:,} matched, skipped ({rule['skipped']})"
            )
            continue
        validated = rule["athena"] + rule["pack"]
        print(
            f"    {name}: {rule['matched']:,} matched, {validated:,} validated "
            f"(Athena {rule['athena']:,}, pack {rule['pack']:,}), "
            f"{rule['tagged']:,} tagged"
        )
    layouts = stats.get("layouts") or {}
    if any(layouts.values()):
        print(
            "  Built-in layouts and parent reference (unique codes): "
            f"{sum(layouts.values()):,} validated (Athena {layouts['athena']:,}, "
            f"pack {layouts['pack']:,})"
        )
    if stats["hierarchy"]:
        print("  Hierarchy rules (same-dataset parents):")
    for rule in stats["hierarchy"]:
        print(
            f"    {rule['id']} [{rule['mode']}]: {rule['links']:,} parents added "
            f"to {rule['codes']:,} codes"
        )
    if stats["packs"]:
        print(f"  Ontology files used, from {stats.get('pack_source')}:")
    for name, pack in stats["packs"].items():
        release = f" {pack['release']}" if pack.get("release") else ""
        print(
            f"    {name}{release}: {pack['shards']:,} of {pack['available']:,} "
            f"files ({pack['downloaded']:,} downloaded, {pack['bytes']:,} bytes)"
        )


def _coverage_value(count: int, total: int) -> str:
    return f"{count:,} ({count / total:.1%})" if total else "0 (0.0%)"


def _athena_matches(candidates: pl.LazyFrame, config: EnrichmentConfig) -> pl.LazyFrame:
    if config.csv_dir is not None:
        matches = _csv_matches(candidates, config.csv_dir, config)
    else:
        matches = _postgres_matches(candidates, config.postgres or "", config)
    if not config.parent_codes:
        return matches
    return _with_truncation_parents(matches, config)


def _truncations(code: str) -> list[str]:
    """Shorter codes of ``code``, nearest first, without a trailing dot."""

    prefixes: list[str] = []
    for end in range(len(code) - 1, 0, -1):
        prefix = code[:end].rstrip(".")
        if prefix and prefix not in prefixes:
            prefixes.append(prefix)
    return prefixes


def _with_truncation_parents(
    matches: pl.LazyFrame, config: EnrichmentConfig
) -> pl.LazyFrame:
    """Add each valid shorter code of a truncation vocabulary as a parent."""

    found = (
        matches.collect(engine="streaming")
        .select(list(_MATCH_SCHEMA))
        .cast(_MATCH_SCHEMA)  # type: ignore[arg-type]
    )
    keys = (
        found.select(_MATCH_KEYS)
        .unique()
        .filter(pl.col("vocabulary_id").is_in(list(_TRUNCATION_VOCABULARIES)))
    )
    wanted = sorted(
        {
            (vocabulary, prefix)
            for vocabulary, code in keys.select("vocabulary_id", "concept_code").rows()
            for prefix in _truncations(code)
        }
    )
    if not wanted:
        return found.lazy()
    lookup = pl.DataFrame(
        [(f"{vocabulary}//{code}", vocabulary, code, 0) for vocabulary, code in wanted],
        schema=_CANDIDATE_SCHEMA,
        orient="row",
    ).lazy()
    plain = replace(config, parent_codes=False, child_codes=False, sibling_codes=False)
    valid = {
        (row["vocabulary_id"], row["concept_code"]): row["description"]
        for row in _athena_matches(lookup, plain).collect().iter_rows(named=True)
    }
    rows = [
        {
            **key,
            "_relationship": "parent",
            "_related_vocabulary_id": key["vocabulary_id"],
            "_related_concept_code": prefix,
            "_related_concept_name": valid[(key["vocabulary_id"], prefix)],
        }
        for key in keys.iter_rows(named=True)
        for prefix in _truncations(key["concept_code"])
        if (key["vocabulary_id"], prefix) in valid
    ]
    return pl.concat([found, pl.DataFrame(rows, schema=_MATCH_SCHEMA)]).lazy()


def _components(value: pl.Expr) -> pl.Expr:
    """``VOCABULARY//CODE//...`` parts; ``VOCABULARY/CODE`` splits at its first ``/``."""

    single = value.str.contains("/", literal=True) & ~value.str.contains(
        "//", literal=True
    )
    return (
        pl.when(single)
        .then(value.str.replace("/", "//", literal=True))
        .otherwise(value)
        .str.split("//")
    )


def _code_candidates(
    frame: pl.LazyFrame, offset: int = 0, dataset: frozenset[str] = frozenset()
) -> pl.LazyFrame:
    """Heuristic layout candidates; ``offset`` shifts their ranks after rules.

    A parent in ``dataset`` is another code of the table, so it is not a candidate.
    """

    code = pl.col("code").cast(pl.String)
    codes = frame.select(
        code.alias("_target_code"), _components(code).alias("_parts")
    ).unique()
    candidates = [
        codes.select(
            "_target_code",
            pl.col("_parts").list.get(0, null_on_oob=True).alias("vocabulary_id"),
            pl.col("_parts").list.get(1, null_on_oob=True).alias("concept_code"),
            pl.lit(offset, dtype=pl.UInt8).alias("_rank"),
        ),
        codes.filter(pl.col("_parts").list.len() == 3).select(
            "_target_code",
            pl.col("_parts").list.get(0).alias("vocabulary_id"),
            pl.col("_parts").list.get(2).alias("concept_code"),
            pl.lit(offset + 1, dtype=pl.UInt8).alias("_rank"),
        ),
    ]
    schema = frame.collect_schema()
    parent_type = schema.get("parent_codes")
    # Every parent reference is a candidate at the same rank, so the parent order
    # does not decide the match: MEDS gives parent_codes no order, and MEDS-Extract
    # collects it with a union whose order changes from run to run. Ties are
    # broken by vocabulary and code (packs) or by the lowest concept_id (Athena).
    if isinstance(parent_type, pl.List) and parent_type.inner == pl.String:
        reference = pl.col("parent_codes")
    elif parent_type == pl.String:
        reference = pl.col("parent_codes").str.split("|")
    else:
        reference = None
    if reference is not None:
        own, parts = pl.col("_own"), pl.col("_parts")

        def undotted(index: int, values: pl.Expr) -> pl.Expr:
            return values.list.get(index, null_on_oob=True).str.replace_all(
                ".", "", literal=True
            )

        # A reference to another code of the code's own vocabulary is a parent,
        # not the code (LOINC/2160-0 under LOINC/LP14355-9). The same code written
        # with its dots still is the code (ICD10CM//I5023 as ICD10CM/I50.23).
        same_vocabulary = (own.list.len() > 1) & (
            own.list.get(0) == parts.list.get(0, null_on_oob=True)
        ).fill_null(False)
        same_code = (undotted(1, parts) == undotted(1, own)).fill_null(False) | (
            undotted(1, parts) == undotted(2, own)
        ).fill_null(False)
        references = (
            frame.select(
                code.alias("_target_code"),
                _components(code).alias("_own"),
                reference.alias("_reference"),
            )
            .explode("_reference")
            .drop_nulls("_reference")
            .filter(
                ~pl.col("_reference").is_in(_literal_set(dataset))
                if dataset
                else pl.lit(True)
            )
            .with_columns(_components(pl.col("_reference")).alias("_parts"))
            .filter(~same_vocabulary | same_code)
            .unique()
        )
        candidates.append(
            references.select(
                "_target_code",
                pl.col("_parts").list.get(0, null_on_oob=True).alias("vocabulary_id"),
                pl.col("_parts").list.get(1, null_on_oob=True).alias("concept_code"),
                pl.lit(offset + _PARENT_REFERENCE_RANK, dtype=pl.UInt8).alias("_rank"),
            )
        )
    return (
        pl.concat(candidates)
        .filter(
            pl.col("vocabulary_id").is_not_null()
            & (pl.col("vocabulary_id") != "")
            & pl.col("concept_code").is_not_null()
            & (pl.col("concept_code") != "")
        )
        .unique()
    )


def _vocabulary_reference(value: str | None) -> str | None:
    """A ``parent_codes`` entry as ``VOCABULARY//CODE``, if it names one."""

    if not value:
        return None
    if "//" not in value:
        value = value.replace("/", "//", 1)
    vocabulary, _, rest = value.partition("//")
    code = rest.split("//", 1)[0]
    return f"{vocabulary}//{code}" if vocabulary and code else None


def _parent_lists(frame: pl.LazyFrame) -> dict[str, list[str]]:
    """Existing non-null ``parent_codes`` entries per code, in order."""

    schema = frame.collect_schema()
    if "parent_codes" not in schema:
        return {}
    parents = pl.col("parent_codes")
    if schema["parent_codes"] == pl.String:
        parents = parents.str.split("|")
    data = frame.select(
        pl.col("code").cast(pl.String),
        parents.cast(pl.List(pl.String), strict=False),
    ).collect(engine="streaming")
    result: dict[str, list[str]] = {}
    for code, values in data.iter_rows():
        if values:
            result.setdefault(code, []).extend(value for value in values if value)
    return result


def _parent_references(lists: dict[str, list[str]]) -> dict[str, list[str]]:
    """The distinct ``VOCABULARY//CODE`` references among each code's parents."""

    result = {}
    for code, values in lists.items():
        keys = [key for value in values if (key := _vocabulary_reference(value))]
        if keys:
            result[code] = list(dict.fromkeys(keys))
    return result


def _reference_stats(
    lists: dict[str, list[str]],
    found: Collection[str],
    dataset: frozenset[str],
) -> dict[str, int]:
    """Count the vocabulary references and the in-dataset parents apart.

    Every parent is looked up, so a code of the table that a vocabulary holds
    (``LOINC/2160-0`` in a table of LOINC codes) is a vocabulary reference. The
    other codes of the table among the parents are in-dataset parents, not
    references that were not found.
    """

    references: set[str] = set()
    dataset_parents: set[str] = set()
    for code, values in lists.items():
        for value in values:
            key = _vocabulary_reference(value)
            if value != code and value in dataset and key not in found:
                dataset_parents.add(value)
            elif key:
                references.add(key)
    return {"references": len(references), "dataset_parents": len(dataset_parents)}


def _reference_candidates(keys: list[str]) -> pl.LazyFrame:
    return pl.DataFrame(
        [(_REFERENCE_TARGET + key, *key.split("//", 1), 0) for key in keys],
        schema=_CANDIDATE_SCHEMA,
        orient="row",
    ).lazy()


#: A looked-up reference: its name, its ancestors, and the ancestors' names.
Reference = tuple[str | None, list[str], Names]


def _split_references(
    collapsed: pl.DataFrame,
) -> tuple[pl.DataFrame, dict[str, Reference]]:
    """Separate looked-up references from code matches: key -> reference."""

    is_reference = pl.col("code").str.starts_with(_REFERENCE_TARGET)
    found = {
        row["code"][len(_REFERENCE_TARGET) :]: (
            row["_athena_description"],
            list(row["_athena_parent_codes"] or ()),
            _name_map(row["_athena_parent_names"]),
        )
        for row in collapsed.filter(is_reference).iter_rows(named=True)
    }
    return collapsed.filter(~is_reference), found


def _empty_record() -> dict[str, Any]:
    return {
        **dict.fromkeys(_FIELDS),
        **{label: {} for label in _NAMES.values()},
        _MATCH_RANK: None,
    }


def _athena_record(row: dict[str, Any]) -> dict[str, Any]:
    """A record from a row of :func:`_collapse_matches`."""

    return {
        **{name: row[f"_athena_{name}"] for name in _FIELDS},
        **{label: _name_map(row[f"_athena_{label}"]) for label in _NAMES.values()},
        _MATCH_RANK: row[_MATCH_RANK],
    }


def _add_reference_parents(
    records: dict[str, dict[str, Any]],
    references: dict[str, list[str]],
    found: dict[str, Reference],
) -> None:
    """Name each code's existing parent references and add their ancestors.

    A parent's ancestors are ancestors of the code, so they are appended like any
    other parent. The references themselves keep their place in the existing list;
    only their names are recorded.
    """

    for code, keys in references.items():
        resolved = [key for key in keys if key in found]
        if not resolved:
            continue
        record = records.setdefault(code, _empty_record())
        codes = list(record["parent_codes"] or [])
        names = record["parent_names"]
        seen = {_reference_key(item) for item in codes}
        for key in resolved:
            _, ancestors, ancestor_names = found[key]
            for ancestor in ancestors:
                if _reference_key(ancestor) not in seen:
                    seen.add(_reference_key(ancestor))
                    codes.append(ancestor)
                    if ancestor in ancestor_names:
                        names.setdefault(ancestor, ancestor_names[ancestor])
        record["parent_codes"] = codes or None
        record[_REFERENCE_NAMES] = {
            key: name for key in resolved if (name := found[key][0]) is not None
        }


def _enrichment_frame(records: dict[str, dict[str, Any]]) -> pl.LazyFrame:
    columns: dict[str, list[Any]] = {name: [] for name in _ENRICHMENT_SCHEMA}
    for code, record in records.items():
        columns["code"].append(code)
        columns[_MATCH_RANK].append(record[_MATCH_RANK])
        own = _reference_key(code)
        for name in _FIELDS:
            value = record[name]
            if name in _RELATIONSHIPS:
                # A code is never its own parent, child or sibling. Codes that already are
                # vocabulary references (OMOP-style ICD10PCS//0DTJ4ZZ or ICD10PCS/0DTJ4ZZ)
                # would otherwise list their own rule reference.
                kept = [item for item in value or () if _reference_key(item) != own]
                names = record[_NAMES[name]] or {}
                columns[f"_athena_{name}"].append(kept or None)
                columns[f"_athena_{_NAMES[name]}"].append(
                    _map_entries({item: names[item] for item in kept if item in names})
                    or None
                )
                continue
            columns[f"_athena_{name}"].append(value)
        columns[f"_athena_{_REFERENCE_NAMES}"].append(
            _map_entries(record.get(_REFERENCE_NAMES) or {}) or None
        )
    return pl.DataFrame(columns, schema=_ENRICHMENT_SCHEMA).lazy()


def _athena_enrichment(
    released: pl.LazyFrame,
    config: EnrichmentConfig,
    stats: dict[str, Any],
    dataset: frozenset[str] = frozenset(),
) -> pl.LazyFrame:
    """Athena matches of the codes, with their existing parent references looked up."""

    lists = _parent_lists(released) if config.parent_codes else {}
    references = _parent_references(lists)
    keys = sorted({key for values in references.values() for key in values})
    candidates = pl.concat(
        [_code_candidates(released, dataset=dataset), _reference_candidates(keys)]
    )
    matches, found = _split_references(
        _collapse_matches(
            _athena_matches(candidates, config), _PARENT_REFERENCE_RANK
        ).collect()
    )
    records = {
        row["code"]: _athena_record(row) for row in matches.iter_rows(named=True)
    }
    _add_reference_parents(records, references, found)
    stats["references"] = {
        **_reference_stats(lists, found, dataset),
        "resolved": len(found),
        "athena": len(found),
        "pack": 0,
    }
    return _enrichment_frame(records)


def _rule_enrichment(
    released: pl.LazyFrame,
    config: EnrichmentConfig,
    stats: dict[str, Any],
    dataset: frozenset[str] = frozenset(),
) -> tuple[pl.LazyFrame, int]:
    """Resolve codes through rules, Athena, packs, and same-table hierarchy.

    Rule candidates rank before the heuristic layouts. Athena and the packs see
    the same candidates; for each code the best rank wins, and on a tie Athena
    wins over a pack. A tag only counts when nothing validates. When a code is
    validated by both, Athena's scalar fields are kept and the pack's hierarchy
    is merged in, since Athena's ``CONCEPT_ANCESTOR`` has no hierarchy for
    non-standard vocabularies such as ICD-10-CM. Existing parent references are
    looked up in both as well.
    """

    rules = config.rules
    assert rules is not None
    vocabulary_rules = rules.vocabulary_rules
    offset = len(vocabulary_rules)
    codes = (
        released.select(pl.col("code").cast(pl.String))
        .unique()
        .drop_nulls()
        .sort("code")
        .collect(engine="streaming")
        .get_column("code")
        .to_list()
    )
    table = set(codes)
    athena_enabled = config.csv_dir is not None or config.postgres is not None
    packs: OntologyPacks | None = None

    def ontology_packs() -> OntologyPacks:
        nonlocal packs
        if packs is None:
            packs = OntologyPacks(
                config.ontology_source, config.ontology_ref, offline=config.offline
            )
        return packs

    rule_stats = [
        {
            "id": rule.id,
            "kind": "crosswalk" if isinstance(rule, CrosswalkRule) else "ontology",
            "vocabulary": rule.vocabulary,
            "validate": rule.validate,
            "matched": 0,
            "athena": 0,
            "pack": 0,
            "tagged": 0,
            "skipped": (
                "packs disabled"
                if isinstance(rule, CrosswalkRule) and not config.packs
                else "no Athena source"
                if rule.validate == "athena" and not athena_enabled
                else None
            ),
        }
        for rule in vocabulary_rules
    ]
    hits: dict[str, list[tuple[int, tuple[str, ...]]]] = {}
    for index, rule in enumerate(vocabulary_rules):
        if isinstance(rule, CrosswalkRule):
            keys = {code: key for code in codes if (key := rule.key(code))}
            mapping = (
                rule.mapping(ontology_packs().crosswalk(rule.table))
                if keys and config.packs
                else {}
            )
            resolved_values = {code: mapping.get(key, ()) for code, key in keys.items()}
        else:
            resolved_values = {
                code: (value,) for code in codes if (value := rule.resolve(code))
            }
        for code, values in resolved_values.items():
            if values:
                hits.setdefault(code, []).append((index, values))
                rule_stats[index]["matched"] += 1

    layouts = _code_candidates(released, offset, dataset).collect(engine="streaming")
    lists = _parent_lists(released)
    parent_references = _parent_references(lists) if config.parent_codes else {}
    reference_keys = sorted(
        {key for keys in parent_references.values() for key in keys}
    )
    athena: dict[str, dict[str, Any]] = {}
    found_athena: dict[str, Reference] = {}
    if athena_enabled:
        rule_candidates = pl.DataFrame(
            [
                (code, vocabulary_rules[index].vocabulary, value, index)
                for code, matches in hits.items()
                for index, values in matches
                for value in values
            ],
            schema=_CANDIDATE_SCHEMA,
            orient="row",
        ).lazy()
        candidates = pl.concat(
            [rule_candidates, layouts.lazy(), _reference_candidates(reference_keys)]
        )
        collapsed, found_athena = _split_references(
            _collapse_matches(
                _athena_matches(candidates, config), offset + _PARENT_REFERENCE_RANK
            ).collect()
        )
        athena = {row["code"]: row for row in collapsed.iter_rows(named=True)}

    requested: dict[str, set[str]] = {}
    for matches in hits.values():
        for index, values in matches:
            rule = vocabulary_rules[index]
            if rule.validate == "pack" and config.packs:
                requested.setdefault(rule.vocabulary, set()).update(values)
    # The built-in layouts and the existing parent references are looked up in
    # every pack of their vocabulary, like rule codes.
    available = (
        set(ontology_packs().vocabularies())
        if config.packs and (layouts.height or reference_keys)
        else set()
    )
    layout_hits: dict[str, list[tuple[int, str, str]]] = {}
    for target, vocabulary, value, rank in layouts.iter_rows():
        if vocabulary in available:
            requested.setdefault(vocabulary, set()).add(value)
            layout_hits.setdefault(target, []).append((rank, vocabulary, value))
    for key in reference_keys:
        vocabulary, value = key.split("//", 1)
        if vocabulary in available:
            requested.setdefault(vocabulary, set()).add(value)
    entries: dict[tuple[str, str], PackEntry] = {}
    for vocabulary, values in sorted(requested.items()):
        found = ontology_packs().lookup(
            vocabulary,
            values,
            child_depth=config.child_depth if config.child_codes else 0,
            siblings=config.sibling_codes,
            hierarchy=config.loinc_hierarchy and vocabulary == "LOINC",
        )
        entries.update(((vocabulary, code), entry) for code, entry in found.items())

    records: dict[str, dict[str, Any]] = {}
    resolved: dict[str, tuple[int, str]] = {}
    vocabulary_parents: dict[str, list[str]] = {}
    layout_stats = {"athena": 0, "pack": 0}
    for code in codes:
        matched = athena.get(code)
        athena_rank = None if matched is None else matched[_MATCH_RANK]
        choice = None
        # A tag (validate: none) is a fallback: any later candidate that validates,
        # through a pack or Athena, wins over it.
        tag = None
        for index, values in hits.get(code, ()):
            if athena_rank is not None and athena_rank <= index:
                break
            rule = vocabulary_rules[index]
            if rule.validate == "pack":
                found = [
                    value for value in values if (rule.vocabulary, value) in entries
                ]
                if found:
                    choice = (index, (found[0],))
                    break
            elif rule.validate == "none" and tag is None:
                tag = (index, values)
        layout = None
        if choice is None:
            # A built-in layout or the parent reference that a pack validates;
            # these rank after the rules and lose ties to Athena.
            layout = next(
                (
                    (rank, vocabulary, value)
                    for rank, vocabulary, value in sorted(layout_hits.get(code, ()))
                    if (vocabulary, value) in entries
                    and (athena_rank is None or rank < athena_rank)
                ),
                None,
            )
        if choice is None and layout is None and matched is None:
            choice = tag
        if layout is not None:
            rank, vocabulary, value = layout
            record = _empty_record()
            record[_MATCH_RANK] = rank
            record["vocabulary_id"] = vocabulary
            record["concept_code"] = value
            # The code, or the reference it was matched by, already names this
            # vocabulary code, so only its hierarchy is added.
            _add_vocabulary(
                record,
                f"{vocabulary}//{value}",
                entries[(vocabulary, value)],
                vocabulary,
                include_self=False,
            )
            layout_stats["pack"] += 1
            records[code] = record
        elif choice is None and matched is not None:
            record = _athena_record(matched)
            reference = f"{record['vocabulary_id']}//{record['concept_code']}"
            if athena_rank < offset:
                rule = vocabulary_rules[athena_rank]
                entry = entries.get((rule.vocabulary, record["concept_code"]))
                _add_vocabulary(record, reference, entry, rule.vocabulary)
                resolved[code] = (athena_rank, reference)
                vocabulary_parents[code] = record["parent_codes"][1:]
                rule_stats[athena_rank]["athena"] += 1
            else:
                entry = entries.get((record["vocabulary_id"], record["concept_code"]))
                if entry is not None:
                    _add_vocabulary(
                        record,
                        reference,
                        entry,
                        record["vocabulary_id"],
                        include_self=False,
                    )
                layout_stats["athena"] += 1
            records[code] = record
        elif choice is not None:
            index, values = choice
            rule = vocabulary_rules[index]
            record = _empty_record()
            record[_MATCH_RANK] = index
            references = [f"{rule.vocabulary}//{value}" for value in values]
            if rule.validate == "pack":
                record["vocabulary_id"] = rule.vocabulary
                record["concept_code"] = values[0]
                _add_vocabulary(
                    record,
                    references[0],
                    entries[(rule.vocabulary, values[0])],
                    rule.vocabulary,
                )
                vocabulary_parents[code] = record["parent_codes"][1:]
                rule_stats[index]["pack"] += 1
            else:
                record["parent_codes"] = references
                vocabulary_parents[code] = []
                rule_stats[index]["tagged"] += 1
            resolved[code] = (index, references[0])
            records[code] = record

    found: dict[str, Reference] = {}
    for key in reference_keys:
        vocabulary, value = key.split("//", 1)
        hit, entry = found_athena.get(key), entries.get((vocabulary, value))
        if hit is None and entry is None:
            continue
        name, ancestors, names = hit if hit is not None else (None, [], {})
        if entry is not None:
            ancestors, names = list(ancestors), dict(names)
            for item, label in _pack_names(
                vocabulary, entry.ancestors, entry.ancestor_names
            ):
                if item not in ancestors:
                    ancestors.append(item)
                if label is not None:
                    names.setdefault(item, label)
            name = name or entry.description
        found[key] = (name, ancestors, names)
    _add_reference_parents(records, parent_references, found)

    hierarchy_stats = []
    if config.parent_codes and rules.hierarchy:
        before = {code: set(values) for code, values in lists.items()}
        added: dict[str, list[str]] = {}
        for rule in rules.hierarchy:
            if rule.mode == "ontology":
                proposals = _ontology_parents(
                    rule, resolved, vocabulary_parents, vocabulary_rules
                )
            else:
                proposals = {}
                for code in codes:
                    parents = [
                        parent
                        for parent in rule.candidates(code)
                        if parent != code and parent in table
                    ]
                    if parents:
                        proposals[code] = parents[:1] if rule.nearest_only else parents
            links = gained = 0
            for code, parents in proposals.items():
                existing = added.setdefault(code, [])
                new = [parent for parent in parents if parent not in existing]
                existing.extend(new)
                fresh = sum(parent not in before.get(code, ()) for parent in new)
                links += fresh
                gained += fresh > 0
            hierarchy_stats.append(
                {"id": rule.id, "mode": rule.mode, "codes": gained, "links": links}
            )
        for code, parents in added.items():
            if not parents:
                continue
            record = records.setdefault(code, _empty_record())
            current = record["parent_codes"] or []
            record["parent_codes"] = current + [p for p in parents if p not in current]

    stats["rules"] = rule_stats
    stats["layouts"] = layout_stats
    stats["references"] = {
        **_reference_stats(lists if config.parent_codes else {}, found, dataset),
        "resolved": len(found),
        "athena": len(found_athena),
        "pack": sum(tuple(key.split("//", 1)) in entries for key in reference_keys),
    }
    stats["hierarchy"] = hierarchy_stats
    stats["packs"] = dict(packs.stats) if packs is not None else {}
    stats["pack_source"] = packs.describe() if packs is not None else None
    stats["athena"] = athena_enabled
    return _enrichment_frame(records), offset + _PARENT_REFERENCE_RANK


def _add_vocabulary(
    record: dict[str, Any],
    reference: str,
    entry: PackEntry | None,
    vocabulary: str,
    *,
    include_self: bool = True,
) -> None:
    """Put a rule's own code first in its parents and merge the pack hierarchy.

    ``include_self=False`` leaves the code out, for codes that already name it
    themselves or through their parent reference. Every added code's name goes into
    the names map of its list (``parent_names`` and so on); a known name is never
    replaced.
    """

    def merge(field: str, extra: list[tuple[str, str | None]]) -> None:
        codes = list(record[field] or [])
        listed = set(codes)
        names = record[_NAMES[field]]
        for code, name in extra:
            if code not in listed:
                listed.add(code)
                codes.append(code)
            if name is not None:
                names.setdefault(code, name)
        record[field] = codes

    own = record["description"]
    if own is None and entry is not None:
        own = entry.description
    parents = [code for code in record["parent_codes"] or () if code != reference]
    if include_self:
        parents.insert(0, reference)
        if own is not None:
            record["parent_names"][reference] = own
    else:
        record["parent_names"].pop(reference, None)
    record["parent_codes"] = parents
    if entry is not None:
        merge(
            "parent_codes",
            _pack_names(vocabulary, entry.ancestors, entry.ancestor_names),
        )
        merge("child_codes", _pack_names(vocabulary, entry.children, entry.child_names))
        merge(
            "sibling_codes",
            _pack_names(vocabulary, entry.siblings, entry.sibling_names),
        )
        if record["description"] is None:
            record["description"] = entry.description


def _pack_names(
    vocabulary: str, values: tuple[str, ...], names: tuple[str | None, ...]
) -> list[tuple[str, str | None]]:
    """A pack entry's related codes as ``VOCABULARY//CODE``, each with its name."""

    padded = (*names, *[None] * (len(values) - len(names)))
    return [(f"{vocabulary}//{value}", name) for value, name in zip(values, padded)]


def _ontology_parents(
    rule: Any,
    resolved: dict[str, tuple[int, str]],
    vocabulary_parents: dict[str, list[str]],
    vocabulary_rules: tuple[Any, ...],
) -> dict[str, list[str]]:
    """Same-table codes whose resolved code is an ancestor, nearest first."""

    eligible = {
        code: reference
        for code, (index, reference) in resolved.items()
        if not rule.rules or vocabulary_rules[index].id in rule.rules
    }
    by_reference: dict[str, list[str]] = {}
    for code, reference in sorted(eligible.items()):
        by_reference.setdefault(reference, []).append(code)
    proposals = {}
    for code in eligible:
        found = [
            other
            for ancestor in vocabulary_parents.get(code, ())
            for other in by_reference.get(ancestor, ())
            if other != code
        ]
        found = list(dict.fromkeys(found))
        if rule.nearest_only and len(found) > 1:
            found = [
                other
                for other in found
                if not any(
                    eligible[other] in vocabulary_parents.get(nearer, ())
                    for nearer in found
                    if nearer != other
                )
            ]
        if found:
            proposals[code] = found
    return proposals


def _csv_matches(
    candidates: pl.LazyFrame, directory: Path, config: EnrichmentConfig
) -> pl.LazyFrame:
    directory = Path(directory).expanduser().resolve()
    concepts = _scan_vocabulary_table(
        directory,
        "CONCEPT",
        {
            "concept_id": pl.Int64,
            "concept_name": pl.String,
            "domain_id": pl.String,
            "vocabulary_id": pl.String,
            "concept_code": pl.String,
            "standard_concept": pl.String,
            "invalid_reason": pl.String,
        },
    ).filter(pl.col("invalid_reason").is_null())

    # If any of the hierarchy options are requested, load CONCEPT_ANCESTOR and
    # filter out any ancestor/descendant pairs that are also reversed in the table.
    if config.child_codes or config.sibling_codes or config.parent_codes:
        hierarchy = _scan_vocabulary_table(
            directory,
            "CONCEPT_ANCESTOR",
            {
                "ancestor_concept_id": pl.Int64,
                "descendant_concept_id": pl.Int64,
                "min_levels_of_separation": pl.Int64,
            },
        ).filter(
            (pl.col("min_levels_of_separation") > 0)
            & (pl.col("ancestor_concept_id") != pl.col("descendant_concept_id"))
        )
        reverse = hierarchy.select(
            pl.col("descendant_concept_id").alias("ancestor_concept_id"),
            pl.col("ancestor_concept_id").alias("descendant_concept_id"),
        ).unique()
        hierarchy = hierarchy.join(
            reverse,
            on=["ancestor_concept_id", "descendant_concept_id"],
            how="anti",
        )
    matches = (
        candidates.join(
            concepts,
            on=["vocabulary_id", "concept_code"],
            how="inner",
        )
        .select(
            "_target_code",
            "_rank",
            pl.col("concept_name").alias("description"),
            "vocabulary_id",
            "concept_id",
            "concept_code",
            "domain_id",
            "standard_concept",
        )
        .unique()
    )
    related = concepts.select(
        pl.col("concept_id").alias("_related_concept_id"),
        pl.col("vocabulary_id").alias("_related_vocabulary_id"),
        pl.col("concept_code").alias("_related_concept_code"),
        pl.col("concept_name").alias("_related_concept_name"),
    )
    # Each relationship maps a matched concept_id to a _related_concept_id.
    edges = {}
    if config.parent_codes:
        edges["parent"] = hierarchy.select(
            pl.col("descendant_concept_id").alias("concept_id"),
            pl.col("ancestor_concept_id").alias("_related_concept_id"),
        )
    if config.child_codes:
        edges["child"] = hierarchy.filter(
            pl.col("min_levels_of_separation") <= config.child_depth
        ).select(
            pl.col("ancestor_concept_id").alias("concept_id"),
            pl.col("descendant_concept_id").alias("_related_concept_id"),
        )
    if config.sibling_codes:
        parents = (
            hierarchy.select(
                pl.col("descendant_concept_id").alias("concept_id"),
                pl.col("ancestor_concept_id").alias("_parent_concept_id"),
            )
            .join(
                concepts.select(pl.col("concept_id").alias("_parent_concept_id")),
                on="_parent_concept_id",
                how="inner",
            )
            .unique()
        )
        children = hierarchy.filter(pl.col("min_levels_of_separation") == 1).select(
            pl.col("ancestor_concept_id").alias("_parent_concept_id"),
            pl.col("descendant_concept_id").alias("_related_concept_id"),
        )
        edges["sibling"] = (
            parents.join(children, on="_parent_concept_id", how="inner")
            .filter(pl.col("_related_concept_id") != pl.col("concept_id"))
            .select("concept_id", "_related_concept_id")
        )
    return pl.concat(
        [
            matches.select(
                *_MATCH_KEYS,
                *(
                    pl.lit(None, dtype=pl.String).alias(name)
                    for name in tuple(_MATCH_SCHEMA)[-4:]
                ),
            ),
            *(
                matches.join(pairs, on="concept_id", how="inner")
                .join(related, on="_related_concept_id", how="inner")
                .select(
                    *_MATCH_KEYS,
                    pl.lit(relationship).alias("_relationship"),
                    "_related_vocabulary_id",
                    "_related_concept_code",
                    "_related_concept_name",
                )
                for relationship, pairs in edges.items()
            ),
        ]
    )


#: Vocabulary file suffixes, in the order a table's single file is looked for.
_VOCABULARY_SUFFIXES = (
    ".parquet",
    ".csv",
    ".csv.gz",
    ".tsv",
    ".tsv.gz",
    ".txt",
    ".txt.gz",
)


def _vocabulary_format(path: Path) -> str | None:
    name = path.name.casefold()
    if name.endswith(".parquet"):
        return "Parquet"
    if name.removesuffix(".gz").endswith((".csv", ".tsv", ".txt")):
        return "CSV"
    return None


def _scan_vocabulary_table(
    directory: Path, table: str, columns: dict[str, pl.DataType]
) -> pl.LazyFrame:
    """Scan one vocabulary table of ``directory``, as Athena or an OMOP export holds it.

    Names are matched case-insensitively. The table is the first of
    ``table.parquet``, ``table.csv``, ``table.csv.gz``, ``table.tsv``,
    ``table.tsv.gz``, ``table.txt``, ``table.txt.gz`` and a folder ``table/`` of
    shards in one format (Parquet, or CSV of those suffixes; searched recursively,
    names starting with ``.`` or ``_`` skipped). Other candidates are ignored with
    a warning. A CSV's delimiter is detected from its header line.
    """

    name = table.casefold()
    entries: dict[str, list[Path]] = {}
    if directory.is_dir():
        for entry in directory.iterdir():
            entries.setdefault(entry.name.casefold(), []).append(entry)
    candidates: list[tuple[str, list[Path]]] = []
    for key in (*(f"{name}{suffix}" for suffix in _VOCABULARY_SUFFIXES), name):
        found = entries.get(key, [])
        if len(found) > 1:
            raise ValueError(
                f"vocabulary table {table} is ambiguous in {directory}: "
                f"{sorted(path.name for path in found)} differ only in case"
            )
        if not found:
            continue
        path = found[0]
        if key != name and path.is_file():
            candidates.append((path.name, [path]))
        elif key == name and path.is_dir():
            shards = sorted(
                shard
                for shard in path.rglob("*")
                if shard.is_file()
                and not shard.name.startswith((".", "_"))
                and _vocabulary_format(shard) is not None
            )
            formats = {_vocabulary_format(shard) for shard in shards}
            if len(formats) > 1:
                raise ValueError(
                    f"vocabulary folder {path} mixes Parquet and CSV shards; "
                    "keep one format per table"
                )
            if shards:
                plural = "" if len(shards) == 1 else "s"
                candidates.append(
                    (f"{path.name}/ ({len(shards):,} shard{plural})", shards)
                )
    if not candidates:
        raise FileNotFoundError(
            f"vocabulary table {table} not found in {directory}: tried {name}.parquet, "
            f"{name}.csv[.gz], {name}.tsv[.gz], {name}.txt[.gz] and a folder {name}/ "
            "of such shards (names are case-insensitive)"
        )
    (source, paths), *ignored = candidates
    if ignored:
        logger.warning(
            "vocabulary table %s: reading %s, ignoring %s",
            table,
            source,
            ", ".join(other for other, _ in ignored),
        )
    else:
        logger.info("vocabulary table %s: reading %s", table, source)
    # Each file is scanned on its own: shards may differ in column case, order,
    # delimiter and type (Int32, Int64, Decimal or string identifiers).
    frames = [
        _scan_vocabulary_parquet(path, columns)
        if _vocabulary_format(path) == "Parquet"
        else _scan_vocabulary_csv(path, columns)
        for path in paths
    ]
    return frames[0] if len(frames) == 1 else pl.concat(frames, how="vertical")


def _vocabulary_columns(
    path: Path, names: Sequence[str], columns: dict[str, pl.DataType]
) -> list[pl.Expr]:
    available = {name.strip('"').casefold(): name for name in names}
    missing = set(columns) - set(available)
    if missing:
        raise ValueError(f"{path.name} is missing columns: {sorted(missing)}")
    expressions = []
    for name, dtype in columns.items():
        column = pl.col(available[name]).cast(dtype, strict=False)
        # An empty string is null, so that an empty invalid_reason is valid.
        if dtype == pl.String:
            column = pl.when(column != "").then(column)
        expressions.append(column.alias(name))
    return expressions


def _scan_vocabulary_parquet(
    path: Path, columns: dict[str, pl.DataType]
) -> pl.LazyFrame:
    frame = pl.scan_parquet(path)
    names = frame.collect_schema().names()
    return frame.select(_vocabulary_columns(path, names, columns))


def _scan_vocabulary_csv(path: Path, columns: dict[str, pl.DataType]) -> pl.LazyFrame:
    opener = gzip.open if path.name.casefold().endswith(".gz") else open
    with opener(path, "rt", newline="", encoding="utf-8-sig") as file:
        line = file.readline()
    # Athena's downloads are tab-separated and unquoted: their concept names hold
    # stray quotes. OMOP exports are usually comma-separated with standard quoting.
    separator = max(("\t", ",", ";", "|"), key=line.count)
    quote_char = None if separator == "\t" else '"'
    reader = csv.reader(
        [line],
        delimiter=separator,
        quoting=csv.QUOTE_NONE if quote_char is None else csv.QUOTE_MINIMAL,
    )
    header = next(reader, [])
    return pl.scan_csv(
        path,
        separator=separator,
        quote_char=quote_char,
        null_values=[""],
        infer_schema_length=0,
    ).select(_vocabulary_columns(path, header, columns))


def _postgres_matches(
    candidates: pl.LazyFrame, connection: str, config: EnrichmentConfig
) -> pl.LazyFrame:
    requested = candidates.collect(engine="streaming")
    if requested.is_empty():
        return pl.DataFrame(schema=_MATCH_SCHEMA).lazy()
    if any(
        "\n" in value or "\r" in value
        for row in requested.iter_rows()
        for value in row
        if isinstance(value, str)
    ):
        raise ValueError("PostgreSQL enrichment does not accept newlines in codes")

    data = io.StringIO()
    writer = csv.writer(data, lineterminator="\n")
    writer.writerow(["_target_code", "vocabulary_id", "concept_code", "_rank"])
    writer.writerows(requested.iter_rows())
    # Each relationship joins a chosen concept m to a ``related`` concept.
    joins = {}
    if config.parent_codes:
        joins["parent"] = """
JOIN hierarchy h ON h.descendant_concept_id = m.concept_id
JOIN concept related ON related.concept_id = h.ancestor_concept_id
"""
    if config.child_codes:
        joins["child"] = f"""
JOIN hierarchy h ON h.ancestor_concept_id = m.concept_id
                AND h.min_levels_of_separation <= {config.child_depth}
JOIN concept related ON related.concept_id = h.descendant_concept_id
"""
    if config.sibling_codes:
        joins["sibling"] = """
JOIN hierarchy parent_h ON parent_h.descendant_concept_id = m.concept_id
JOIN concept parent ON parent.concept_id = parent_h.ancestor_concept_id
                   AND parent.invalid_reason IS NULL
JOIN hierarchy child_h ON child_h.ancestor_concept_id = parent_h.ancestor_concept_id
                      AND child_h.min_levels_of_separation = 1
JOIN concept related ON related.concept_id = child_h.descendant_concept_id
                    AND related.concept_id <> m.concept_id
"""
    relationship_queries = [
        f"""
SELECT m._target_code, m._rank, m.concept_id,
       '{relationship}'::text AS _relationship,
       related.vocabulary_id AS _related_vocabulary_id,
       related.concept_code AS _related_concept_code,
       related.concept_name AS _related_concept_name
FROM chosen m{join}WHERE related.invalid_reason IS NULL
"""
        for relationship, join in joins.items()
    ]
    relationships = (
        "\nUNION ALL\n".join(relationship_queries)
        or """
SELECT NULL::text AS _target_code, NULL::smallint AS _rank,
       NULL::bigint AS concept_id, NULL::text AS _relationship,
       NULL::text AS _related_vocabulary_id,
       NULL::text AS _related_concept_code,
       NULL::text AS _related_concept_name
WHERE false
"""
    )
    script = f"""
CREATE TEMP TABLE requested (
    _target_code text,
    vocabulary_id text,
    concept_code text,
    _rank smallint
);
COPY requested FROM STDIN WITH (FORMAT csv, HEADER true);
{data.getvalue()}\\.
WITH matches AS (
    SELECT r.*, c.concept_id, c.concept_name, c.domain_id, c.standard_concept
    FROM requested r
    JOIN concept c USING (vocabulary_id, concept_code)
    WHERE c.invalid_reason IS NULL
), chosen AS (
    SELECT * FROM matches m
    WHERE _rank = (SELECT min(_rank) FROM matches WHERE _target_code = m._target_code)
), hierarchy AS (
    SELECT ca.*
    FROM concept_ancestor ca
    WHERE ca.min_levels_of_separation > 0
      AND ca.ancestor_concept_id <> ca.descendant_concept_id
      AND NOT EXISTS (
          SELECT 1
          FROM concept_ancestor rev
          WHERE rev.ancestor_concept_id = ca.descendant_concept_id
            AND rev.descendant_concept_id = ca.ancestor_concept_id
            AND rev.min_levels_of_separation > 0
      )
), relationships AS (
{relationships}
)
SELECT
    m._target_code,
    m._rank,
    m.concept_name AS description,
    m.vocabulary_id,
    m.concept_id,
    m.concept_code,
    m.domain_id,
    m.standard_concept,
    r._relationship,
    r._related_vocabulary_id,
    r._related_concept_code,
    r._related_concept_name
FROM chosen m
LEFT JOIN relationships r
    ON r._target_code = m._target_code
   AND r._rank = m._rank
   AND r.concept_id = m.concept_id
ORDER BY m._target_code, m.concept_id, r._relationship,
         r._related_vocabulary_id, r._related_concept_code;
"""
    try:
        result = subprocess.run(
            ["psql", connection, "-X", "-q", "--csv", "-v", "ON_ERROR_STOP=1"],
            input=script,
            text=True,
            capture_output=True,
            check=False,
        )
    except FileNotFoundError as error:
        raise FileNotFoundError(
            "psql is required for PostgreSQL Athena enrichment"
        ) from error
    if result.returncode:
        message = result.stderr.strip() or "unknown psql error"
        if "no password supplied" in message:
            message += "; set PGPASSWORD in the suMEDS/Jupyter environment"
        raise RuntimeError(f"Athena PostgreSQL query failed: {message}")
    if not result.stdout.strip():
        return pl.DataFrame(schema=_MATCH_SCHEMA).lazy()
    return pl.read_csv(
        io.StringIO(result.stdout),
        null_values=[""],
        schema_overrides=_MATCH_SCHEMA,
    ).lazy()


def _collapse_matches(matches: pl.LazyFrame, parent_rank: int) -> pl.LazyFrame:
    best = matches.with_columns(
        pl.col("_rank").min().over("_target_code").alias("_best_rank")
    ).filter(pl.col("_rank") == pl.col("_best_rank"))
    # Parent references share one rank. The first by vocabulary and code wins, as
    # with packs, so that every setup picks the same one whatever the parent order.
    reference = pl.when(pl.col("_rank") == parent_rank).then(
        pl.concat_str("vocabulary_id", "concept_code", separator="//")
    )
    best = best.filter(
        reference.is_null() | (reference == reference.min().over("_target_code"))
    )
    chosen = best.with_columns(
        pl.col("concept_id").min().over("_target_code").alias("_chosen_concept_id")
    ).filter(pl.col("concept_id") == pl.col("_chosen_concept_id"))
    # A map entry: the related code and its concept name.
    related = pl.struct(
        key=pl.concat_str(
            "_related_vocabulary_id",
            "_related_concept_code",
            separator="//",
            ignore_nulls=False,
        ),
        value=pl.col("_related_concept_name"),
    )

    def entries(relationship: str) -> pl.Expr:
        # One entry per related code, sorted by code, with its concept name.
        values = (
            pl.when(pl.col("_relationship") == relationship)
            .then(related)
            .otherwise(None)
            .drop_nulls()
        )
        values = values.sort_by(values.struct.field("key"))
        return values.filter(values.struct.field("key").is_first_distinct())

    def field(name: str, part: str) -> pl.Expr:
        entry = pl.element().struct
        values = (
            pl.col(name).list.eval(entry.field("key"))
            if part == "code"
            else pl.col(name).list.eval(
                pl.element().filter(entry.field("value").is_not_null())
            )
        )
        return pl.when(pl.col(name).list.len() > 0).then(values).otherwise(None)

    collapsed = chosen.group_by(*_MATCH_KEYS).agg(
        entries(relationship).alias(name)
        for name, relationship in _RELATIONSHIPS.items()
    )
    return collapsed.select(
        pl.col("_target_code").alias("code"),
        pl.col("_rank").alias(_MATCH_RANK),
        *(
            field(name, "code").alias(f"_athena_{name}")
            if name in _RELATIONSHIPS
            else pl.col(name).alias(f"_athena_{name}")
            for name in _FIELDS
        ),
        *(
            field(name, "name").alias(f"_athena_{label}")
            for name, label in _NAMES.items()
        ),
    )
