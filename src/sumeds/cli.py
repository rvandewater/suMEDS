"""Command-line interface for :mod:`sumeds`."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shlex
import sys
import urllib.parse
import urllib.request
from dataclasses import fields, replace
from importlib.metadata import version
from pathlib import Path
from typing import Any, Sequence

import meds

from .config import EnrichmentConfig, SummaryConfig
from .enrich import (
    DATASET_RECORD_KEY,
    RECORD_OPTIONS,
    enrich_file,
    provenance,
    record_failure,
)
from .ontology import (
    DATA_REPOSITORY,
    DEFAULT_REF,
    SOURCE_ENV,
    CrosswalkRule,
    OntologyPacks,
    load_rules,
    registered_rules,
    registered_rules_path,
)
from .summary import summarize
from .unit_siblings import DEFAULT_UNKNOWN_UNIT_COMPONENTS, link_unit_siblings_file
from .units import normalize_units_file

ENRICH_PROG = "suMEDS-enrich"
VOCABULARY_HELP = (
    "Athena download or OMOP vocabulary directory. Per table (concept, "
    "concept_ancestor; names case-insensitive) the first of table.parquet, "
    "table.csv[.gz], table.tsv[.gz], table.txt[.gz] and a folder table/ of shards "
    "in one format is read; a CSV's delimiter is detected from its header"
)
#: Options of the ``sumeds_enrich`` MEDS-Extract stage: the ``suMEDS-enrich`` options, with
#: underscores, by type, plus ``strict``. :func:`stage_argv` turns them into arguments.
STAGE_OPTIONS: dict[str, type] = {
    "rules": str,
    "athena_csv": str,
    "athena_postgres": str,
    "ontology_source": str,
    "ontology_ref": str,
    "offline": bool,
    "packs": bool,
    "loinc_hierarchy": bool,
    "parent_codes": bool,
    "child_codes": bool,
    "sibling_codes": bool,
    "child_depth": int,
    "exclude_self_parent_code": bool,
    "verbose": bool,
    "strict": bool,
}


def build_parser() -> argparse.ArgumentParser:
    """Build the public CLI parser."""

    parser = argparse.ArgumentParser(
        prog="suMEDS",
        description="Create a lazy, privacy-aware MEDS code occurrence catalog.",
    )
    parser.add_argument("dataset_root", type=Path, help="MEDS dataset root")
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        required=True,
        help="output .parquet, .csv, .json, .jsonl, or .ndjson file",
    )
    parser.add_argument("-c", "--config", type=Path, help="YAML configuration file")
    parser.add_argument(
        "--per-split", action=argparse.BooleanOptionalAction, default=None
    )
    parser.add_argument(
        "--split-columns",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add per-split count columns alongside totals",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        help="temporary subject partitions used to bound aggregation memory",
    )
    parser.add_argument(
        "--min-subjects", type=int, help="minimum unique subjects per released code"
    )
    parser.add_argument(
        "--min-split-subjects",
        type=int,
        help="minimum unique subjects per visible wide split cell",
    )
    parser.add_argument("--rare-code-action", choices=("bucket", "drop"))
    parser.add_argument("--rare-code-label", help="label used by bucket mode")
    parser.add_argument(
        "--round-counts-to", type=int, help="round released counts to this multiple"
    )
    parser.add_argument(
        "--numeric-stats",
        nargs="?",
        const="default",
        metavar="STATS",
        help="summarize numeric_value per code; optional comma list of "
        "min,max,mean,median,std,ci,percentiles, 'all' or 'none' (default: "
        "mean,median,std,ci,percentiles). min and max each release one subject's "
        "most extreme measurement and print a warning; prefer percentiles",
    )
    parser.add_argument(
        "--numeric-ci-level",
        type=float,
        help="confidence level for numeric_ci_* columns (default: 0.95)",
    )
    parser.add_argument(
        "--numeric-percentile",
        type=float,
        metavar="Q",
        help="lower percentile for numeric_p_lower; numeric_p_upper uses 1 - Q "
        "(default: 0.05)",
    )
    sources = parser.add_mutually_exclusive_group()
    sources.add_argument(
        "--athena-csv",
        "--vocabulary",
        dest="athena_csv",
        metavar="DIR",
        type=Path,
        help=f"enrich from an {VOCABULARY_HELP}",
    )
    sources.add_argument(
        "--athena-postgres", help="enrich from PostgreSQL using this psql conninfo"
    )
    _add_hierarchy_arguments(parser)
    _add_ontology_arguments(parser)
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="print the enrichment coverage and rule report",
    )
    parser.add_argument("--version", action="version", version=version("suMEDS"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return a process exit code."""

    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = (
            SummaryConfig.from_yaml(args.config) if args.config else SummaryConfig()
        )
        config = config.with_overrides(
            per_split=args.per_split,
            split_columns=args.split_columns,
            partitions=args.partitions,
            min_subjects=args.min_subjects,
            min_split_subjects=args.min_split_subjects,
            rare_code_action=args.rare_code_action,
            rare_code_label=args.rare_code_label,
            round_counts_to=args.round_counts_to,
            numeric_stats=args.numeric_stats,
            numeric_ci_level=args.numeric_ci_level,
            numeric_percentile=args.numeric_percentile,
            enrichment=_enrichment_from_args(args, config.enrichment),
        )
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    try:
        # Only pass verbose when requested, keeping the 3-argument call stable.
        options = {"verbose": True} if args.verbose else {}
        output = summarize(args.dataset_root, args.output, config, **options)
    except Exception as exc:  # CLI boundary: library callers retain typed exceptions.
        parser.exit(1, f"suMEDS: error: {exc}\n")

    print(f"Wrote {output}")
    return 0


def build_enrich_parser() -> argparse.ArgumentParser:
    """Build the standalone enrichment CLI parser."""

    parser = argparse.ArgumentParser(
        prog=ENRICH_PROG,
        description="Enrich MEDS metadata or a suMEDS summary from OHDSI Athena "
        "and/or rules over public ontology packs. Given a MEDS dataset root, enrich "
        "its metadata/codes.parquet in place, with the rules and options recorded in "
        "its metadata/dataset.json unless options override them.",
    )
    parser.add_argument(
        "input",
        type=Path,
        nargs="?",
        help="metadata or summary table, or a MEDS dataset root",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        help="enriched output table, required for a table; may be the input, to "
        "enrich it in place. A dataset root is always enriched in place",
    )
    sources = parser.add_mutually_exclusive_group()
    sources.add_argument(
        "--athena-csv",
        "--vocabulary",
        dest="athena_csv",
        metavar="DIR",
        type=Path,
        help=VOCABULARY_HELP,
    )
    sources.add_argument(
        "--athena-postgres", help="PostgreSQL connection string or conninfo"
    )
    _add_hierarchy_arguments(parser)
    _add_ontology_arguments(parser)
    parser.add_argument(
        "--verbose",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="print the coverage and rule report (default: enabled)",
    )
    failure = parser.add_mutually_exclusive_group()
    failure.add_argument(
        "--soft-fail",
        dest="soft_fail",
        action="store_true",
        default=None,
        help="for ETL runs: if the ontology packs cannot be read, enrich from the "
        "Athena source and rules alone and record it as partial; if enrichment fails, "
        "leave the table as it was. Either way, warn with the command that completes "
        "it, record it in dataset.json, and exit 0",
    )
    failure.add_argument(
        "--strict",
        dest="soft_fail",
        action="store_false",
        default=None,
        help="exit with an error if enrichment fails (the default here; "
        "suMEDS-extract soft-fails unless given this)",
    )
    parser.add_argument(
        "--prefetch",
        action="store_true",
        help="instead of enriching, download every pack, hierarchy and crosswalk table "
        "of the ontology source (--ontology-source, --ontology-ref) into the cache, for "
        "later --offline runs on machines without internet access; with --rules, also "
        "check that the source has everything the rules use",
    )
    parser.add_argument("--version", action="version", version=version("suMEDS"))
    return parser


def enrich_main(argv: Sequence[str] | None = None) -> int:
    """Run standalone enrichment; return an exit code.

    With ``--soft-fail``, as ETLs run it, a failed enrichment leaves the table as it
    was, prints a warning with the command to retry, records the failure in the
    MEDS ``dataset.json`` beside the table, and returns 0. If only the ontology packs
    fail, the table is enriched from its Athena source and rules, recorded as
    ``partial``, and the warning gives the command that adds the packs later.
    """

    parser = build_enrich_parser()
    args = parser.parse_args(argv)
    if args.prefetch:
        return _prefetch(parser, args)
    if args.input is None:
        parser.error("the following arguments are required: input")
    hint = ""
    if args.input.is_dir():
        if args.output is not None:
            parser.error(
                "a MEDS dataset root is enriched in place; -o/--output is only for a table"
            )
        codes = args.input / meds.code_metadata_filepath
        if not codes.is_file():
            parser.error(
                f"{args.input} is a directory, but not a MEDS dataset root with a "
                f"{meds.code_metadata_filepath}"
            )
        args.input = args.output = codes
        try:
            if not _apply_record(args, codes):
                hint = (
                    f" (its dataset.json has no {DATASET_RECORD_KEY} record to reuse)"
                )
        except ValueError as exc:
            parser.error(str(exc))
    elif args.output is None:
        parser.error("the following arguments are required: -o/--output")
    if args.athena_csv is None and args.athena_postgres is None and args.rules is None:
        parser.error(
            "one of the arguments --athena-csv --athena-postgres --rules is required"
            + hint
        )
    outcome: dict[str, Any] = {}
    try:
        output = enrich_file(
            args.input,
            args.output,
            _enrichment_from_args(args),
            verbose=args.verbose,
            allow_partial=args.soft_fail is True,
            retry=_command(args, _needs(args, athena=False), placeholders=True),
            outcome=outcome,
        )
    except Exception as exc:
        if not args.soft_fail:
            parser.exit(1, f"{ENRICH_PROG}: error: {exc}\n")
        _soft_fail(args, exc)
        return 0
    if outcome["status"] == "partial":
        failed = "; ".join(
            f"{name}: {error}" for name, error in outcome["failed"].items()
        )
        print(
            f"{ENRICH_PROG}: warning: enriched {output} partially, without what failed "
            f"({failed or 'in an earlier run'})\n"
            f"{ENRICH_PROG}: warning: once it can be read, complete the enrichment with:\n"
            f"    {_command(args, _needs(args, athena=False), completing=True)}",
            file=sys.stderr,
        )
    if outcome["codes_written"]:
        print(f"Wrote {output}")
    else:
        print(f"Left {output} as it was: the enrichment adds nothing to it")
    return 0


NORMALIZE_UNITS_PROG = "suMEDS-normalize-units"


def normalize_units_main(argv: Sequence[str] | None = None) -> int:
    """Normalise the unit spellings of a MEDS ``codes.parquet`` to UCUM; return an exit code.

    The input is a MEDS dataset root (its ``metadata/codes.parquet`` is normalised in place) or a
    ``codes.parquet`` file (in place, or to ``-o``). See :mod:`sumeds.units`.
    """

    parser = argparse.ArgumentParser(
        prog=NORMALIZE_UNITS_PROG,
        description="Rewrite the unit column of a MEDS codes.parquet as canonical UCUM "
        "codes, keeping the recorded spelling in unit_source_value; unknown spellings "
        "are kept as they are.",
    )
    parser.add_argument(
        "input", type=Path, help="a MEDS dataset root, or a codes.parquet file"
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        help="where to write a codes.parquet given as input (default: in place)",
    )
    parser.add_argument("--version", action="version", version=version("suMEDS"))
    args = parser.parse_args(argv)
    if args.input.is_dir():
        if args.output is not None:
            parser.error(
                "a MEDS dataset root is normalised in place; -o/--output is only for a file"
            )
        args.input = args.input / meds.code_metadata_filepath
    if not args.input.is_file():
        parser.error(f"{args.input} is not a file")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    try:
        counts = normalize_units_file(args.input, args.output)
    except Exception as exc:
        parser.exit(1, f"{NORMALIZE_UNITS_PROG}: error: {exc}\n")
    print(
        f"Wrote {args.output or args.input}: {counts['rewritten']:,} of "
        f"{counts['rows_with_unit']:,} units rewritten, "
        f"{counts['unknown_kept']:,} unknown kept"
    )
    return 0


LINK_UNIT_SIBLINGS_PROG = "suMEDS-link-unit-siblings"


def link_unit_siblings_main(argv: Sequence[str] | None = None) -> int:
    """Link the unit siblings of a MEDS ``codes.parquet``; return an exit code.

    The input is a MEDS dataset root (its ``metadata/codes.parquet`` is changed in place) or a
    ``codes.parquet`` file (in place, or to ``-o``). See :mod:`sumeds.unit_siblings`.
    """

    parser = argparse.ArgumentParser(
        prog=LINK_UNIT_SIBLINGS_PROG,
        description="Give codes that differ only in their last (unit) component the code "
        "without it as a parent in parent_codes, and that stem a row of its own.",
    )
    parser.add_argument(
        "input", type=Path, help="a MEDS dataset root, or a codes.parquet file"
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        help="where to write a codes.parquet given as input (default: in place)",
    )
    parser.add_argument(
        "--unknown-unit-component",
        dest="unknown_unit_components",
        action="append",
        metavar="COMPONENT",
        help="a last code component that stands for an unrecorded unit (repeatable; default: "
        + ", ".join(DEFAULT_UNKNOWN_UNIT_COMPONENTS)
        + ")",
    )
    parser.add_argument(
        "--no-unknown-unit-components",
        action="store_true",
        help="leave codes with an unknown-unit component out of sibling groups",
    )
    parser.add_argument(
        "--link-single-units",
        action="store_true",
        help="also give a code ending in its (recorded) unit its stem when it has no sibling",
    )
    parser.add_argument(
        "--unknown-unit-prefix",
        dest="unknown_unit_prefixes",
        action="append",
        metavar="PREFIX",
        help="with --link-single-units: also give a code ending in an unknown-unit component "
        "its stem when it has no real-unit sibling, if the stem starts with PREFIX "
        "(repeatable; e.g. INFUSION//START//)",
    )
    parser.add_argument(
        "--stem-description",
        choices=["shared", "without_unit"],
        default="without_unit",
        help="how a stem row's description is chosen (default: without_unit)",
    )
    parser.add_argument(
        "--description-unit-pattern",
        metavar="REGEX",
        help="a unit stated in a description: group 'unit', or else group 1",
    )
    parser.add_argument(
        "--description-unit",
        dest="description_units",
        action="append",
        metavar="UNIT",
        help="only these stated units count (repeatable; default: any unit-like one)",
    )
    parser.add_argument(
        "--fill-units",
        choices=["never", "missing", "unknown_component"],
        default="missing",
        help="which codes without a unit get the unit their description states "
        "(default: missing)",
    )
    parser.add_argument("--version", action="version", version=version("suMEDS"))
    args = parser.parse_args(argv)
    if args.no_unknown_unit_components and args.unknown_unit_components:
        parser.error(
            "--no-unknown-unit-components and --unknown-unit-component exclude each other"
        )
    if args.input.is_dir():
        if args.output is not None:
            parser.error(
                "a MEDS dataset root is changed in place; -o/--output is only for a file"
            )
        args.input = args.input / meds.code_metadata_filepath
    if not args.input.is_file():
        parser.error(f"{args.input} is not a file")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    unknown = (
        []
        if args.no_unknown_unit_components
        else args.unknown_unit_components or list(DEFAULT_UNKNOWN_UNIT_COMPONENTS)
    )
    try:
        counts = link_unit_siblings_file(
            args.input,
            args.output,
            unknown_unit_components=unknown,
            link_single_units=args.link_single_units,
            unknown_unit_prefixes=args.unknown_unit_prefixes,
            stem_description=args.stem_description,
            description_unit_pattern=args.description_unit_pattern,
            description_units=args.description_units,
            fill_units=args.fill_units,
        )
    except Exception as exc:
        parser.exit(1, f"{LINK_UNIT_SIBLINGS_PROG}: error: {exc}\n")
    print(
        f"Wrote {args.output or args.input}: {counts['sibling_codes']:,} codes in "
        f"{counts['sibling_groups']:,} unit-sibling groups, "
        + (
            f"{counts['single_unit_codes']:,} codes without a sibling, "
            if args.link_single_units
            else ""
        )
        + (
            f"{counts['unknown_unit_prefix_codes']:,} unknown-unit codes under "
            "--unknown-unit-prefix, "
            if args.unknown_unit_prefixes
            else ""
        )
        + f"{counts['stem_rows_added']:,} stem rows added"
    )
    return 0


def _prefetch(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    """Fill the pack cache with the whole ontology source; check the rules against it."""

    if args.input is not None or args.output is not None:
        parser.error(
            "--prefetch takes no table, dataset root or -o; it only fills the cache"
        )
    if args.athena_csv is not None or args.athena_postgres is not None:
        parser.error("--prefetch fetches ontology packs only; Athena needs no prefetch")
    try:
        packs = OntologyPacks(
            args.ontology_source,
            args.ontology_ref or DEFAULT_REF,
            offline=bool(args.offline),
        )
        totals = packs.prefetch()
        if args.rules is not None:
            available = set(packs.vocabularies())
            for rule in load_rules(args.rules).vocabulary_rules:
                if isinstance(rule, CrosswalkRule):
                    # Cached by now; raises if the source has no such table.
                    packs.crosswalk(rule.table)
                if rule.validate == "pack" and rule.vocabulary not in available:
                    raise ValueError(
                        f"rule {rule.id!r} validates against the {rule.vocabulary} pack, "
                        f"which {packs.describe()} does not have"
                    )
    except Exception as exc:
        parser.exit(1, f"{ENRICH_PROG}: error: {exc}\n")
    if packs.local is not None:
        print(
            f"Checked {totals['files']:,} pack, hierarchy and crosswalk files of the "
            f"local source {packs.local}; a local source needs no cache"
        )
    else:
        print(
            f"Prefetched {packs.describe()}: {totals['files']:,} pack, hierarchy and "
            f"crosswalk files, {totals['downloaded']:,} downloaded "
            f"({totals['bytes']:,} bytes), cached in {packs.cache}"
        )
    return 0


def stage_argv(
    input_path: str | Path, output_path: str | Path, options: dict[str, Any]
) -> list[str]:
    """``suMEDS-enrich`` arguments for the ``sumeds_enrich`` stage's ``options``.

    Each option is a :data:`STAGE_OPTIONS` name; ``None`` leaves it at its default. A
    boolean ``x_y`` becomes ``--x-y`` or ``--no-x-y``. ``strict`` (default false) chooses
    ``--strict`` over ``--soft-fail``.
    """

    argv = [str(input_path), "-o", str(output_path)]
    for name, kind in STAGE_OPTIONS.items():
        value = options.get(name)
        flag = "--" + name.replace("_", "-")
        if name == "strict":
            value = False if value is None else value
        if value is None:
            continue
        if kind is bool:
            if not isinstance(value, bool):
                raise ValueError(
                    f"option {name!r} must be true or false, got {value!r}"
                )
            if name == "strict":
                argv.append("--strict" if value else "--soft-fail")
            else:
                argv.append(flag if value else "--no-" + flag[2:])
        elif kind is int:
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(f"option {name!r} must be an integer, got {value!r}")
            argv += [flag, str(value)]
        else:
            if not isinstance(value, (str, Path)) or not str(value).strip():
                raise ValueError(f"option {name!r} must be a non-empty string")
            argv += [flag, str(value)]
    return argv


def _apply_record(args: argparse.Namespace, codes: Path) -> bool:
    """Fill the options not given from the dataset's enrichment record, if it has one.

    Paths are never recorded, so an Athena download, a rules file that is not
    registered, or a local pack source must be given again. Returns whether a record
    was found.
    """

    path = codes.with_name(Path(meds.dataset_metadata_filepath).name)
    try:
        metadata = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    record = metadata.get(DATASET_RECORD_KEY) if isinstance(metadata, dict) else None
    if not isinstance(record, dict):
        return False
    where = f"the {DATASET_RECORD_KEY} record of {path}"
    options = record.get("options") or {}
    if not isinstance(options, dict):
        raise ValueError(f"{where} has invalid options")
    for name in RECORD_OPTIONS:
        if getattr(args, name) is None and name in options:
            setattr(args, name, options[name])

    rules = record.get("rules")
    if args.rules is None and rules is not None:
        if not isinstance(rules, str) or rules not in registered_rules():
            raise ValueError(
                f"{where} names the rules {rules!r}, which no installed package "
                "registers; pass the rules file with --rules FILE"
            )
        args.rules = Path(rules)  # as the CLI passes a name
    sources = record.get("sources")
    athena = sources.get("athena") if isinstance(sources, dict) else None
    # Athena already applied to codes.parquet need not be given again to add the rules
    # and packs, which is how a partial enrichment is completed.
    applied = isinstance(athena, dict) and athena.get("status") == "applied"
    if (
        record.get("athena") is True
        and not (applied and rules is not None)
        and args.athena_csv is None
        and args.athena_postgres is None
    ):
        raise ValueError(
            f"{where} used an Athena download, whose location is not recorded; pass "
            "--athena-csv DIR or --athena-postgres CONNINFO, or enrich the table "
            "itself (INPUT -o OUTPUT) to choose the sources anew"
        )
    source = record.get("ontology_source")
    if (
        isinstance(source, str)
        and args.ontology_source is None
        and not os.environ.get(SOURCE_ENV)
    ):
        if source.startswith(f"{DATA_REPOSITORY}@"):
            if args.ontology_ref is None:
                args.ontology_ref = source.partition("@")[2]
        elif source.startswith(("http://", "https://")):
            args.ontology_source = source
        elif args.packs is not False:
            raise ValueError(
                f"{where} used a local ontology pack source, whose location is not "
                "recorded; pass --ontology-source DIR"
            )
    return True


def _soft_fail(args: argparse.Namespace, error: Exception) -> None:
    """Record the failure beside the table and print a warning with the retry command."""

    output = args.output.expanduser().resolve()
    fields_ = _provenance_from_args(args)
    needs = _needs(args)
    # The error in the record names none of those paths, nor the connection.
    redact: dict[str, str] = {}

    def hide(value: str | Path, placeholder: str) -> None:
        path = Path(value).expanduser()
        for form in (str(value), str(path), str(path.resolve())):
            redact[form] = placeholder

    if needs and needs[0][0] == "--rules" and len(args.rules.parts) > 1:
        hide(args.rules, "<RULES_FILE>")  # a bare name is no path
    if args.athena_csv is not None:
        hide(args.athena_csv, "<ATHENA_DIR>")
    if args.athena_postgres is not None:
        redact[args.athena_postgres] = "<CONNINFO>"
    source = args.ontology_source or os.environ.get(SOURCE_ENV)
    if fields_["ontology_source"] == "local" and source:
        parsed = urllib.parse.urlsplit(source)
        hide(
            urllib.request.url2pathname(parsed.path)
            if parsed.scheme == "file"
            else source,
            "<PACKS_DIR>",
        )
    written = record_failure(
        output,
        fields_,
        error,
        _command(args, needs, placeholders=True),
        redact=redact,
    )
    root = output.parent.parent
    note = (
        f"; recorded as not enriched in {root / meds.dataset_metadata_filepath}"
        if written
        else ""
    )
    print(
        f"{ENRICH_PROG}: warning: enrichment failed and {output} was left as it "
        f"was{note}: {error}\n"
        f"{ENRICH_PROG}: warning: once the cause is fixed, enrich it with:\n"
        f"    {_command(args, needs)}",
        file=sys.stderr,
    )


def _needs(
    args: argparse.Namespace, *, athena: bool = True
) -> list[tuple[str, str, str]]:
    """What a record cannot hold: (flag, value for the warning, placeholder).

    ``athena=False`` leaves out the Athena source, for the command that completes a
    partial enrichment, which needs only the rules and packs.
    """

    fields_ = _provenance_from_args(args)
    needs = []
    if args.rules is not None and fields_["rules"] not in registered_rules():
        needs.append(("--rules", str(args.rules), "<RULES_FILE>"))
    if athena and args.athena_csv is not None:
        needs.append(("--athena-csv", str(args.athena_csv), "<ATHENA_DIR>"))
    if athena and args.athena_postgres is not None:
        needs.append(("--athena-postgres", "<CONNINFO>", "<CONNINFO>"))
    if fields_["ontology_source"] == "local" and not os.environ.get(SOURCE_ENV):
        needs.append(("--ontology-source", str(args.ontology_source), "<PACKS_DIR>"))
    return needs


def _command(
    args: argparse.Namespace,
    needs: list[tuple[str, str, str]],
    *,
    placeholders: bool = False,
    completing: bool = False,
) -> str:
    """The ``suMEDS-enrich`` command that enriches the output again, with ``needs``.

    A MEDS dataset's codes are enriched again through its root, with the recorded
    options; with ``placeholders`` (for a record), the root and the ``needs`` are
    placeholders. Another table is enriched again from the input, or, ``completing``
    a partial enrichment, from the output, with its rules.
    """

    output = args.output.expanduser().resolve()
    root = output.parent.parent
    if placeholders:
        return " ".join(
            [ENRICH_PROG, "<MEDS_ROOT>", *(f"{f} {p}" for f, _, p in needs)]
        )
    if (
        output == (root / meds.code_metadata_filepath)
        and (root / meds.dataset_metadata_filepath).is_file()
    ):
        command = [ENRICH_PROG, str(root)]
    else:
        source = args.output if completing else args.input
        command = [ENRICH_PROG, str(source), "-o", str(args.output)]
        if (
            completing
            and args.rules is not None
            and all(flag != "--rules" for flag, _, _ in needs)
        ):
            command += ["--rules", str(args.rules)]
    command += [item for flag, value, _ in needs for item in (flag, value)]
    return shlex.join(command)


def _provenance_from_args(args: argparse.Namespace) -> dict[str, Any]:
    """The record fields of the enrichment ``args`` ask for, valid or not."""

    defaults = {item.name: item.default for item in fields(EnrichmentConfig)}
    rules = sha256 = None
    if args.rules is not None:
        name = str(args.rules)
        registered = name in registered_rules()
        rules = name if registered else args.rules.name
        try:
            path = registered_rules_path(name) if registered else args.rules
            sha256 = hashlib.sha256(Path(path).expanduser().read_bytes()).hexdigest()
        except (OSError, ValueError):
            pass
    return provenance(
        rules,
        sha256,
        athena=args.athena_csv is not None or args.athena_postgres is not None,
        ontology_source=args.ontology_source,
        ontology_ref=args.ontology_ref or DEFAULT_REF,
        options={
            name: defaults[name] if getattr(args, name) is None else getattr(args, name)
            for name in RECORD_OPTIONS
        },
    )


def _add_hierarchy_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--parent-codes",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add all valid ancestors (default: enabled)",
    )
    parser.add_argument(
        "--child-codes",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add valid descendants (default: disabled)",
    )
    parser.add_argument(
        "--sibling-codes",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add valid children of ancestor codes (default: disabled)",
    )
    parser.add_argument(
        "--exclude-self-parent-code",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="remove an existing parent reference used as the Athena lookup; this is the only "
        "enrichment option that deletes existing metadata (default: disabled)",
    )
    parser.add_argument(
        "--child-depth",
        type=int,
        help="maximum descendant depth (default: 3)",
    )


def _add_ontology_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--rules",
        type=Path,
        help="sumeds-rules/0.1 YAML with ontology, crosswalk and hierarchy rules",
    )
    parser.add_argument(
        "--ontology-source",
        metavar="URL_OR_DIR",
        help="ontology pack repository: http(s) or file:// URL, or a local "
        "directory (default: $SUMEDS_ONTOLOGY_SOURCE or the SumMEDS GitHub repo)",
    )
    parser.add_argument(
        "--ontology-ref",
        metavar="REF",
        help="release tag of the default GitHub pack repository "
        f"(default: {DEFAULT_REF})",
    )
    parser.add_argument(
        "--offline",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="use only cached or local ontology packs (default: disabled)",
    )
    parser.add_argument(
        "--packs",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="fetch ontology packs and crosswalk tables (default: enabled); with "
        "--no-packs, rules validate codes against Athena only and crosswalk rules "
        "are skipped",
    )
    parser.add_argument(
        "--loinc-hierarchy",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="add the LOINC Parts of the LOINC multiaxial hierarchy pack as parents "
        "of LOINC codes, named in parent_names (default: disabled)",
    )


def _enrichment_from_args(
    args: argparse.Namespace, current: EnrichmentConfig | None = None
) -> EnrichmentConfig | None:
    config = current
    source: dict[str, object] = {}
    if args.athena_csv is not None or args.athena_postgres is not None:
        source = {"csv_dir": args.athena_csv, "postgres": args.athena_postgres}
    if args.rules is not None:
        source["rules"] = args.rules
    if source:
        # A CLI source replaces the YAML source but keeps its hierarchy options.
        config = replace(current, **source) if current else EnrichmentConfig(**source)
    options = {
        "parent_codes": args.parent_codes,
        "child_codes": args.child_codes,
        "sibling_codes": args.sibling_codes,
        "exclude_self_parent_code": args.exclude_self_parent_code,
        "child_depth": args.child_depth,
        "ontology_source": args.ontology_source,
        "ontology_ref": args.ontology_ref,
        "offline": args.offline,
        "packs": args.packs,
        "loinc_hierarchy": args.loinc_hierarchy,
    }
    if config is None:
        if any(value is not None for value in options.values()):
            raise ValueError(
                "hierarchy and ontology options require an Athena enrichment "
                "source or --rules"
            )
        return None
    return config.with_overrides(**options)


if __name__ == "__main__":
    raise SystemExit(main())
