"""Lazy code occurrence summaries with rare-code masking."""

from __future__ import annotations

import re
import shutil
import warnings
from pathlib import Path
from statistics import NormalDist
from typing import Callable, Sequence
from uuid import uuid4

import polars as pl
import pyarrow as pa

from .config import EXTREMA_STATS, SummaryConfig
from .enrich import _coverage, _enrich, _print_enrichment_report
from .io import output_format, scan_table, sink_table
from .scan import (
    code_modifier_columns,
    dataset_root,
    read_dataset_metadata,
    scan_code_metadata,
    scan_events,
    scan_subject_splits,
)

_COUNT_COLUMNS = ("event_count", "subject_count")
_RESERVED_COLUMNS = {*_COUNT_COLUMNS, "is_static", "is_masked", "split"}
_NUMERIC_PARTIALS = (
    "_numeric_count",
    "_numeric_subjects",
    "_numeric_min",
    "_numeric_max",
    "_numeric_mean",
    "_numeric_m2",
)
_EXACT_PARTIALS = (
    "_numeric_p_lower",
    "_numeric_p_upper",
    "_numeric_lower_tail",
    "_numeric_upper_tail",
)


def code_occurrences(
    events: pl.LazyFrame,
    keys: Sequence[str],
    splits: Sequence[str] = (),
) -> pl.LazyFrame:
    """Count total and optional named-split events and unique subjects lazily."""

    return _code_occurrences(events, keys, _split_columns(splits))


def _code_occurrences(
    events: pl.LazyFrame,
    keys: Sequence[str],
    split_columns: Sequence[tuple[str, str, str]],
    numeric: bool = False,
    timed: bool = False,
) -> pl.LazyFrame:
    expressions = _count_expressions(split_columns)
    if timed:
        # Timed events per cell; partitions add, and zero means the cell is static.
        expressions.append(pl.col("_timed").sum().cast(pl.UInt64).alias("_timed_count"))
    if numeric:
        expressions.extend(_numeric_partial_expressions())
    if split_columns:
        expressions.append(
            pl.col("split")
            .is_null()
            .sum()
            .cast(pl.UInt64)
            .alias("_missing_split_count")
        )
    return _aggregate(events, keys, expressions)


def _partition_by_hash(
    frame: pl.LazyFrame, path: Path, partitions: int, column: str = "subject_id"
) -> dict[str, Path]:
    # ponytail: fixed-count disk partitions trade I/O for bounded group state.
    key = (pl.col(column).hash(seed=0) % partitions).alias("_partition")
    # PartitionBy replaced PartitionByKey in Polars 1.37.
    partition = (
        pl.PartitionBy(path, key=key, include_key=False)
        if hasattr(pl, "PartitionBy")
        else pl.PartitionByKey(path, by=key, include_key=False)
    )
    frame.sink_parquet(
        partition,
        compression="lz4",
        row_group_size=10_000,
        maintain_order=False,
        mkdir=True,
    )
    return {
        child.name: child
        for child in (path.iterdir() if path.is_dir() else ())
        if child.is_dir() and any(child.glob("*.parquet"))
    }


def _scan_partition(path: Path) -> pl.LazyFrame:
    return pl.scan_parquet([str(file) for file in sorted(path.glob("*.parquet"))])


def _partition_events(
    event_path: Path,
    split_parts: dict[str, Path] | None,
    validate_splits: bool,
) -> pl.LazyFrame:
    events = _scan_partition(event_path)
    if split_parts is None:
        return events
    split_path = split_parts.get(event_path.name)
    if split_path is None:
        return events.with_columns(pl.lit(None, dtype=pl.String).alias("split"))
    splits = _scan_partition(split_path)
    if validate_splits:
        duplicate = (
            splits.group_by("subject_id").len().filter(pl.col("len") > 1).limit(1)
        )
        _raise_if_any(duplicate, "subject_splits contains duplicate subject IDs")
    return events.join(splits, on="subject_id", how="left")


def _aggregate(
    frame: pl.LazyFrame, keys: Sequence[str], expressions: Sequence[pl.Expr]
) -> pl.LazyFrame:
    return (
        frame.group_by(list(keys)).agg(expressions)
        if keys
        else frame.select(expressions)
    )


def _sum_counts(
    frame: pl.LazyFrame,
    keys: Sequence[str],
    columns: Sequence[str],
    extra: Sequence[pl.Expr] = (),
) -> pl.LazyFrame:
    expressions = [pl.col(name).sum().cast(pl.UInt64).alias(name) for name in columns]
    return _aggregate(frame, keys, [*expressions, *extra])


def _sink_partials(
    event_parts: dict[str, Path],
    partial_dir: Path,
    partial: Callable[[Path], pl.LazyFrame],
) -> pl.LazyFrame:
    partial_dir.mkdir(parents=True)
    paths = []
    for name, event_path in sorted(event_parts.items()):
        path = partial_dir / f"{name}.parquet"
        partial(event_path).sink_parquet(path, compression="lz4", maintain_order=False)
        paths.append(str(path))
    return pl.scan_parquet(paths)


def _sink_partitioned_counts(
    event_parts: dict[str, Path],
    split_parts: dict[str, Path] | None,
    keys: Sequence[str],
    split_columns: Sequence[tuple[str, str, str]],
    partial_dir: Path,
    output: Path,
    numeric: bool = False,
) -> None:
    if not event_parts:
        raise ValueError("MEDS data contains no events")
    partials = _sink_partials(
        event_parts,
        partial_dir,
        lambda path: _code_occurrences(
            _partition_events(path, split_parts, validate_splits=True),
            keys,
            split_columns,
            numeric,
            timed=True,
        ),
    )
    names = [*_COUNT_COLUMNS, *_split_count_names(split_columns), "_timed_count"]
    if split_columns:
        names.append("_missing_split_count")
    # Subjects occur in exactly one hash partition, so exact subject counts add.
    _sum_counts(
        partials, keys, names, _merge_numeric_partials() if numeric else ()
    ).sink_parquet(output, maintain_order=False)


def summarize(
    root: str | Path,
    output: str | Path,
    config: SummaryConfig | None = None,
    *,
    verbose: bool = False,
) -> Path:
    """Write a privacy-aware MEDS code catalog and return its path.

    Projected event rows are partitioned by subject on disk so exact distinct
    counts remain additive with bounded aggregation state. Bucket mode reuses
    those partitions to count the exact subject union across rare codes.
    ``verbose=True`` prints the enrichment coverage and rule report.
    """

    config = config or SummaryConfig()
    root = dataset_root(root)
    output = Path(output).expanduser().resolve()
    format_ = output_format(output)
    if output.is_relative_to(root / "data") or output.is_relative_to(root / "metadata"):
        raise ValueError("output must not overwrite MEDS data or metadata")
    output.parent.mkdir(parents=True, exist_ok=True)

    metadata_json = read_dataset_metadata(root)
    modifiers = code_modifier_columns(metadata_json)
    metadata, metadata_keys = _keyed_metadata(scan_code_metadata(root), modifiers)
    numeric_stats = config.numeric_stats
    _warn_extrema(numeric_stats)
    events = scan_events(root, modifiers, numeric=bool(numeric_stats), timed=True)
    splits = None
    scope: list[str] = []
    split_columns: list[tuple[str, str, str]] = []
    if config.per_split or config.split_columns:
        splits = scan_subject_splits(root)
        if config.split_columns:
            split_values = (
                splits.select("split")
                .unique()
                .sort("split")
                .collect(engine="streaming")
                .get_column("split")
                .to_list()
            )
            if not split_values:
                raise ValueError("subject_splits contains no splits")
            split_columns = _split_columns(split_values)
        if config.per_split:
            scope.append("split")

    count_keys = [*scope, "code", *modifiers]
    metadata_columns = _metadata_columns(
        metadata.collect_schema(), metadata_keys, modifiers
    )
    split_count_names = _split_count_names(split_columns)
    numeric_columns = _numeric_columns(numeric_stats)
    token = uuid4().hex
    counts_path = output.with_name(f".{output.name}.{token}.counts.parquet")
    staged_path = output.with_name(f".{output.name}.{token}.tmp{output.suffix}")
    work_path = output.with_name(f".{output.name}.{token}.work")
    report = None
    stats: dict = {}

    try:
        event_parts = _partition_by_hash(
            events, work_path / "events", config.partitions
        )
        split_parts = (
            _partition_by_hash(splits, work_path / "splits", config.partitions)
            if splits is not None
            else None
        )
        _sink_partitioned_counts(
            event_parts,
            split_parts,
            count_keys,
            split_columns,
            work_path / "counts",
            counts_path,
            numeric=bool(numeric_stats),
        )
        counts = pl.scan_parquet(counts_path)
        if config.per_split:
            missing_split = counts.filter(pl.col("split").is_null()).limit(1)
        elif config.split_columns:
            missing_split = counts.filter(pl.col("_missing_split_count") > 0).limit(1)
            counts = counts.drop("_missing_split_count")
        else:
            missing_split = None
        if missing_split is not None:
            _raise_if_any(
                missing_split,
                "subject_splits does not cover every event subject",
            )
        # Static: every event of the cell has a null time (MEDS's static
        # measurements). Only this boolean is released, never the timed count.
        safe = counts.filter(
            pl.col("subject_count") >= config.min_subjects
        ).with_columns((pl.col("_timed_count") == 0).alias("is_static"))
        if split_columns:
            safe = _mask_split_counts(safe, split_columns, config.min_split_subjects)
        if config.rare_code_action == "bucket":
            # Released codes need not have metadata, so check counts, not metadata.
            _raise_if_any(
                safe.filter(pl.col("code") == config.rare_code_label).limit(1),
                f"rare_code_label already exists: {config.rare_code_label!r}",
            )
        if numeric_stats:
            exact_stats = None
            if {"median", "percentiles"} & set(numeric_stats):
                exact_stats = _sink_exact_statistics(
                    event_parts,
                    split_parts if config.per_split else None,
                    safe.select(count_keys),
                    count_keys,
                    work_path / "exact",
                    median="median" in numeric_stats,
                    percentile=(
                        config.numeric_percentile
                        if "percentiles" in numeric_stats
                        else None
                    ),
                )
            safe = _numeric_statistics(safe, exact_stats, count_keys, config)
        released_keys = safe.select(metadata_keys).unique()
        exact = metadata.join(
            released_keys, on=metadata_keys, how="semi", nulls_equal=True
        )
        _validate_metadata(exact, metadata_keys, [*split_count_names, *numeric_columns])
        # Modifier values always come from the counts, so each released row keeps
        # its own, whichever modifiers the metadata is keyed by.
        common = _join_metadata(safe, exact, metadata, released_keys, metadata_keys)
        common = common.with_columns(pl.lit(False).alias("is_masked"))
        count_columns = [*_COUNT_COLUMNS, *split_count_names]
        columns = [
            *scope,
            *metadata_columns,
            *count_columns,
            "is_static",
            *numeric_columns,
            "is_masked",
        ]
        common = _round_counts(
            common,
            config.round_counts_to,
            [*count_columns, *numeric_columns[:1]],
        ).select(columns)

        frames = [common]
        if config.rare_code_action == "bucket":
            rare_keys = counts.filter(
                pl.col("subject_count") < config.min_subjects
            ).select(count_keys)
            bucket = _partitioned_rare_bucket(
                event_parts,
                split_parts,
                rare_keys,
                metadata_columns,
                scope,
                count_keys,
                split_columns,
                config,
                work_path / "rare",
            )
            # Mixed-code values have no meaning, so the bucket carries none.
            bucket = bucket.with_columns(
                pl.lit(None, dtype=pl.Boolean).alias("is_static"),
                *(
                    pl.lit(
                        None, dtype=pl.UInt64 if name == "numeric_count" else pl.Float64
                    ).alias(name)
                    for name in numeric_columns
                ),
            ).select(columns)
            frames.append(bucket)

        result = pl.concat(frames, how="vertical_relaxed").sort(
            [*scope, "code", *modifiers]
        )
        if config.enrichment is not None:
            unenriched = result
            # Parents that are codes of codes.parquet are in-dataset parents, even
            # when the summary does not release them (a unit stem without events).
            dataset_codes = frozenset(
                metadata.select(pl.col("code").cast(pl.String))
                .unique()
                .drop_nulls()
                .collect(engine="streaming")
                .get_column("code")
            )
            result = _enrich(result, config.enrichment, stats, dataset_codes)
        sink_table(result, staged_path, format_)
        staged_path.replace(output)
        if verbose and config.enrichment is not None:
            report = (
                _coverage(unenriched, dataset_codes=dataset_codes),
                _coverage(scan_table(output), dataset_codes=dataset_codes),
            )
    finally:
        counts_path.unlink(missing_ok=True)
        staged_path.unlink(missing_ok=True)
        shutil.rmtree(work_path, ignore_errors=True)

    if report is not None:
        _print_enrichment_report(report, stats)
    return output


def _split_columns(values: Sequence[str]) -> list[tuple[str, str, str]]:
    result = []
    used = set()
    for value in values:
        suffix = re.sub(r"\W+", "_", value).strip("_").lower() or "unnamed"
        names = (f"event_count_{suffix}", f"subject_count_{suffix}")
        if used & set(names):
            raise ValueError("split names produce duplicate output columns")
        used.update(names)
        result.append((value, *names))
    return result


def _split_count_names(split_columns: Sequence[tuple[str, str, str]]) -> list[str]:
    return [name for columns in split_columns for name in columns[1:]]


def _count_expressions(
    split_columns: Sequence[tuple[str, str, str]],
) -> list[pl.Expr]:
    expressions = [
        pl.len().cast(pl.UInt64).alias("event_count"),
        pl.col("subject_id").n_unique().cast(pl.UInt64).alias("subject_count"),
    ]
    for value, event_name, subject_name in split_columns:
        in_split = pl.col("split") == value
        expressions.extend(
            [
                in_split.sum().cast(pl.UInt64).alias(event_name),
                pl.col("subject_id")
                .filter(in_split)
                .n_unique()
                .cast(pl.UInt64)
                .alias(subject_name),
            ]
        )
    return expressions


def _numeric_columns(stats: Sequence[str]) -> list[str]:
    if not stats:
        return []
    names = ["numeric_count"]
    for stat in stats:
        if stat == "ci":
            names.extend(("numeric_ci_lower", "numeric_ci_upper"))
        elif stat == "percentiles":
            names.extend(("numeric_p_lower", "numeric_p_upper"))
        else:
            names.append(f"numeric_{stat}")
    return names


def _numeric_partial_expressions() -> list[pl.Expr]:
    finite = pl.col("numeric_value").is_finite()
    value = pl.col("numeric_value").filter(finite)
    return [
        value.count().cast(pl.UInt64).alias("_numeric_count"),
        pl.col("subject_id")
        .filter(finite)
        .n_unique()
        .cast(pl.UInt64)
        .alias("_numeric_subjects"),
        value.min().alias("_numeric_min"),
        value.max().alias("_numeric_max"),
        value.mean().alias("_numeric_mean"),
        ((value - value.mean()) ** 2).sum().alias("_numeric_m2"),
    ]


def _merge_numeric_partials() -> list[pl.Expr]:
    count = pl.col("_numeric_count")
    mean = (count * pl.col("_numeric_mean")).sum() / count.sum()
    return [
        count.sum().cast(pl.UInt64).alias("_numeric_count"),
        # Subjects occur in one partition, so value-bearing subject counts add.
        pl.col("_numeric_subjects").sum().cast(pl.UInt64).alias("_numeric_subjects"),
        pl.col("_numeric_min").min().alias("_numeric_min"),
        pl.col("_numeric_max").max().alias("_numeric_max"),
        mean.alias("_numeric_mean"),
        # Chan et al. pairwise merge avoids the cancellation of sum-of-squares.
        (pl.col("_numeric_m2") + count * (pl.col("_numeric_mean") - mean) ** 2)
        .sum()
        .alias("_numeric_m2"),
    ]


def _warn_extrema(stats: Sequence[str]) -> None:
    extrema = [f"numeric_{name}" for name in EXTREMA_STATS if name in stats]
    if extrema:
        warnings.warn(
            f"{' and '.join(extrema)} {'release' if len(extrema) > 1 else 'releases'} "
            "one subject's measurement for every code: the most extreme value, which "
            "can identify that person whatever min_subjects is. Prefer numeric_stats "
            "'percentiles' (numeric_p_lower, numeric_p_upper) unless this release has "
            "been reviewed for it.",
            UserWarning,
            stacklevel=3,
        )


def _value_buckets(values: pl.Series) -> pl.Series:
    """Order-preserving buckets of float64 values (sign, exponent, 7 mantissa bits).

    A bucket holds at most 2**16 distinct float32 values, the MEDS value type.
    """
    bits = pl.Series(values.cast(pl.Float64).to_arrow().view(pa.int64()))
    sortable = pl.when(pl.col("b") < 0).then(
        pl.col("b").xor(pl.lit(0x7FFF_FFFF_FFFF_FFFF, dtype=pl.Int64))
    )
    return (
        pl.DataFrame({"b": bits})
        .select((sortable.otherwise(pl.col("b")) // (1 << 45)).alias("_bucket"))
        .to_series()
    )


def _select_ranks(
    counts: pl.LazyFrame, group: list[str], order: str, targets: pl.DataFrame
) -> pl.DataFrame:
    """The ``order`` value at each target's 0-based ``_rank`` within its group.

    ``counts`` holds (group, order, _n). Sorted by (group, order), a running
    count ranks every item, so each answer is the first row whose running count
    passes the group's start plus the rank: an as-of join over all groups at
    once. ``_before`` counts the group's items ranked below that row.
    """
    ranked = (
        counts.group_by(*group, order)
        .agg(pl.col("_n").sum())
        .collect(engine="streaming")
        .sort(*group, order)
        .with_columns(pl.col("_n").cum_sum().alias("_cum"))
    )
    starts = ranked.group_by(group).agg(
        (pl.col("_cum") - pl.col("_n")).min().alias("_start")
    )
    return (
        targets.with_row_index("_i")
        .join(starts, on=group)
        .with_columns((pl.col("_start") + pl.col("_rank") + 1).alias("_r"))
        .sort("_r")
        .join_asof(
            ranked.select(order, "_cum", "_n"),
            left_on="_r",
            right_on="_cum",
            strategy="forward",
        )
        .sort("_i")
        .select(
            order, (pl.col("_cum") - pl.col("_n") - pl.col("_start")).alias("_before")
        )
    )


def _sink_exact_statistics(
    event_parts: dict[str, Path],
    split_parts: dict[str, Path] | None,
    keys: pl.LazyFrame,
    count_keys: Sequence[str],
    output: Path,
    *,
    median: bool,
    percentile: float | None,
) -> pl.LazyFrame:
    """Median and percentiles, with the subjects in each percentile's tail.

    Map: each subject partition counts its occurrences of every (cell, value).
    Reduce: rank selection over those counts finds the bucket holding each
    order statistic, then the value within only those buckets, so memory is
    bounded by buckets, not by the values of the largest code. A second map
    counts the subjects in each tail; subjects lie in one partition, so these
    counts add. Quantiles are Polars' "linear" ones, exactly.
    """

    keys_list = list(count_keys)
    output.mkdir(parents=True)
    keys.sink_parquet(output / "keys.parquet")
    keys = pl.scan_parquet(output / "keys.parquet")
    value = pl.col("numeric_value")

    def values(path: Path) -> pl.LazyFrame:
        return (
            _partition_events(path, split_parts, validate_splits=False)
            .join(keys, on=keys_list, how="semi", nulls_equal=True)
            .filter(value.is_finite())
            .select(*keys_list, "subject_id", value.cast(pl.Float64))
        )

    counts = _sink_partials(
        event_parts,
        output / "counts",
        lambda path: (
            values(path)
            .group_by(*keys_list, "numeric_value")
            .agg(pl.len().cast(pl.UInt64).alias("_n"))
            .with_columns(
                value.map_batches(_value_buckets, return_dtype=pl.Int64).alias(
                    "_bucket"
                )
            )
        ),
    )
    totals = (
        counts.group_by(keys_list, maintain_order=False)
        .agg(pl.col("_n").sum().alias("_total"))
        .collect(engine="streaming")
        .with_row_index("_k")
    )
    wanted = [("numeric_median", 0.5)] if median else []
    if percentile is not None:
        wanted += [
            ("_numeric_p_lower", percentile),
            ("_numeric_p_upper", 1 - percentile),
        ]
    if totals.is_empty():  # no finite value in any released cell
        return keys.clear().with_columns(
            *(pl.lit(None, dtype=pl.Float64).alias(name) for name, _ in wanted),
            *(
                pl.lit(None, dtype=pl.UInt64).alias(f"_numeric_{side}_tail")
                for side in ("lower", "upper")
                if percentile is not None
            ),
        )
    counts = counts.join(
        totals.lazy().select(*keys_list, "_k"), on=keys_list, nulls_equal=True
    ).select("_k", "_bucket", "numeric_value", "_n")

    # Linear quantile q: order statistics floor(h) and floor(h) + 1, h = (N - 1)q.
    targets = pl.concat(
        totals.select(
            "_k",
            pl.lit(name).alias("_name"),
            ((pl.col("_total") - 1) * q).alias("_h"),
            (((pl.col("_total") - 1) * q).floor().cast(pl.UInt64) + step)
            .clip(upper_bound=pl.col("_total") - 1)
            .alias("_rank"),
            pl.lit(step).alias("_step"),
        )
        for name, q in wanted
        for step in (0, 1)
    )
    buckets = _select_ranks(counts, ["_k"], "_bucket", targets.select("_k", "_rank"))
    within = targets.select(
        "_k", buckets["_bucket"], (pl.col("_rank") - buckets["_before"]).alias("_rank")
    )
    needed = counts.join(
        within.select("_k", "_bucket").unique().lazy(),
        on=["_k", "_bucket"],
        how="semi",
    )
    picked = targets.with_columns(
        _select_ranks(needed, ["_k", "_bucket"], "numeric_value", within)[
            "numeric_value"
        ]
    )
    lower = pl.col("numeric_value")
    upper = pl.col("numeric_value_upper")
    proportion = pl.col("_h") - pl.col("_h").floor()
    quantiles = (
        picked.filter(pl.col("_step") == 0)
        .join(
            picked.filter(pl.col("_step") == 1).select(
                "_k", "_name", lower.alias("numeric_value_upper")
            ),
            on=["_k", "_name"],
        )
        # As Polars interpolates, so results match its quantile exactly.
        .select(
            "_k",
            "_name",
            pl.when(lower == upper)
            .then(lower)
            .otherwise(proportion * (upper - lower) + lower)
            .alias("_q"),
        )
        .pivot("_name", index="_k", values="_q")
    )
    exact = totals.join(quantiles, on="_k").select(
        *keys_list, *(name for name, _ in wanted)
    )
    if percentile is None:
        return exact.lazy()

    # A bound is released only if enough subjects lie in the tail it bounds,
    # so it is never one person's (or a few people's) extreme value.
    exact.write_parquet(output / "bounds.parquet")
    bounds = pl.scan_parquet(output / "bounds.parquet")

    def tails(path: Path) -> pl.LazyFrame:
        joined = values(path).join(bounds, on=keys_list, nulls_equal=True)

        def subjects(beyond: pl.Expr, name: str) -> pl.LazyFrame:
            return (
                joined.filter(beyond)
                .select(*keys_list, "subject_id")
                .unique()
                .group_by(keys_list)
                .agg(pl.len().alias(name))
            )

        return subjects(
            value <= pl.col("_numeric_p_lower"), "_numeric_lower_tail"
        ).join(
            subjects(value >= pl.col("_numeric_p_upper"), "_numeric_upper_tail"),
            on=keys_list,
            how="full",
            coalesce=True,
            nulls_equal=True,
        )

    names = ["_numeric_lower_tail", "_numeric_upper_tail"]
    summed = _sum_counts(
        _sink_partials(event_parts, output / "tails", tails), keys_list, names
    )
    return bounds.join(summed, on=keys_list, how="left", nulls_equal=True)


def _numeric_statistics(
    frame: pl.LazyFrame,
    exact: pl.LazyFrame | None,
    count_keys: Sequence[str],
    config: SummaryConfig,
) -> pl.LazyFrame:
    if exact is not None:
        frame = frame.join(exact, on=list(count_keys), how="left", nulls_equal=True)
    count = pl.col("_numeric_count").cast(pl.Float64)
    mean = pl.col("_numeric_mean")
    std = pl.when(count > 1).then((pl.col("_numeric_m2") / (count - 1)).sqrt())
    z = NormalDist().inv_cdf((1 + config.numeric_ci_level) / 2)
    margin = z * std / count.sqrt()
    values = {
        "numeric_count": pl.col("_numeric_count"),
        "numeric_min": pl.col("_numeric_min"),
        "numeric_max": pl.col("_numeric_max"),
        "numeric_mean": mean,
        "numeric_median": pl.col("numeric_median"),
        "numeric_std": std,
        "numeric_ci_lower": mean - margin,
        "numeric_ci_upper": mean + margin,
    }
    # Values from fewer than min_subjects people are suppressed like rare codes.
    released = pl.col("_numeric_subjects") >= config.min_subjects
    if "percentiles" in config.numeric_stats:
        for side in ("lower", "upper"):
            tail = pl.col(f"_numeric_{side}_tail") >= config.min_subjects
            values[f"numeric_p_{side}"] = pl.when(tail).then(
                pl.col(f"_numeric_p_{side}")
            )
    frame = frame.with_columns(
        pl.when(released).then(values[name]).alias(name)
        for name in _numeric_columns(config.numeric_stats)
    )
    return frame.drop([*_NUMERIC_PARTIALS, *_EXACT_PARTIALS], strict=False)


def _mask_split_counts(
    frame: pl.LazyFrame,
    split_columns: Sequence[tuple[str, str, str]],
    min_subjects: int,
) -> pl.LazyFrame:
    if min_subjects == 1:
        return frame
    return frame.with_columns(
        pl.when(pl.col(subject_name) >= min_subjects).then(name).alias(name)
        for _, event_name, subject_name in split_columns
        for name in (event_name, subject_name)
    )


def _keyed_metadata(
    metadata: pl.LazyFrame, modifiers: Sequence[str]
) -> tuple[pl.LazyFrame, list[str]]:
    """The code metadata and its keys: code, plus the declared modifiers it has.

    MEDS-Extract writes code metadata keyed by code alone, even with declared
    modifiers; its row then applies to every variant of them. Data modifiers are
    strings, so a modifier column of another scalar type is cast to one. A nested
    one, such as the ``List(String)`` that older MEDS-Extract builds write for every
    extra column, cannot be a key and is dropped: the counts give every row its
    own modifier values anyway.
    """

    schema = metadata.collect_schema()
    present = [name for name in modifiers if name in schema]
    nested = [name for name in present if schema[name].is_nested()]
    keys = [name for name in present if name not in nested]
    metadata = metadata.drop(nested).with_columns(
        pl.col(name).cast(pl.String) for name in keys if schema[name] != pl.String
    )
    return metadata, ["code", *keys]


def _join_metadata(
    safe: pl.LazyFrame,
    exact: pl.LazyFrame,
    metadata: pl.LazyFrame,
    released_keys: pl.LazyFrame,
    keys: Sequence[str],
) -> pl.LazyFrame:
    """Join each released row to its metadata row, falling back to the code's own.

    Metadata keyed by code and modifiers matches exactly where it can. A released
    row without an exact match, such as one whose modifier is null in the data
    while the metadata row has a value, gets the code's row with null modifiers,
    or else the code's only row. A code with several rows and none of them null
    keeps null metadata on such a row: no single row describes it.
    """

    modifiers = list(keys[1:])
    if not modifiers:
        return safe.join(exact, on="code", how="left", nulls_equal=True)
    marker = f"_metadata_match_{uuid4().hex}"
    joined = safe.join(
        exact.with_columns(pl.lit(True).alias(marker)),
        on=list(keys),
        how="left",
        nulls_equal=True,
    )
    unmatched = (
        released_keys.join(
            metadata.select(keys), on=list(keys), how="anti", nulls_equal=True
        )
        .select("code")
        .unique()
    )
    candidates = metadata.join(unmatched, on="code", how="semi").with_columns(
        pl.all_horizontal(pl.col(name).is_null() for name in modifiers).alias(
            f"{marker}_generic"
        ),
        pl.len().over("code").alias(f"{marker}_rows"),
    )
    generic = candidates.filter(pl.col(f"{marker}_generic"))
    _raise_if_any(
        generic.group_by("code").len().filter(pl.col("len") > 1).limit(1),
        f"Code metadata keys are not unique: {list(keys)}",
    )
    only = candidates.filter(pl.col(f"{marker}_rows") == 1).join(
        generic.select("code"), on="code", how="anti"
    )
    values = [
        name for name in metadata.collect_schema().names() if name not in set(keys)
    ]
    fallback = pl.concat([generic, only]).select(
        "code", *(pl.col(name).alias(f"{marker}_{name}") for name in values)
    )
    return (
        joined.join(fallback, on="code", how="left")
        .with_columns(
            pl.when(pl.col(marker))
            .then(pl.col(name))
            .otherwise(pl.col(f"{marker}_{name}"))
            .alias(name)
            for name in values
        )
        .drop(marker, *(f"{marker}_{name}" for name in values))
    )


def _metadata_columns(
    schema: pl.Schema, keys: Sequence[str], modifiers: Sequence[str]
) -> dict[str, pl.DataType]:
    """The metadata columns, with the declared modifiers it lacks after its keys."""

    columns = list(schema.items())
    end = 1 + max(schema.names().index(key) for key in keys)
    absent = [(name, pl.String) for name in modifiers if name not in schema]
    return dict([*columns[:end], *absent, *columns[end:]])


def _validate_metadata(
    metadata: pl.LazyFrame,
    keys: Sequence[str],
    extra_reserved: Sequence[str],
) -> None:
    names = set(metadata.collect_schema().names())
    collisions = names & (_RESERVED_COLUMNS | set(extra_reserved))
    if collisions:
        raise ValueError(
            f"Code metadata uses reserved output columns: {sorted(collisions)}"
        )
    keys = list(keys)
    duplicate = metadata.group_by(keys).len().filter(pl.col("len") > 1).limit(1)
    _raise_if_any(duplicate, f"Code metadata keys are not unique: {keys}")


def _partitioned_rare_bucket(
    event_parts: dict[str, Path],
    split_parts: dict[str, Path] | None,
    rare_keys: pl.LazyFrame,
    metadata_columns: dict[str, pl.DataType],
    scope: Sequence[str],
    count_keys: Sequence[str],
    split_columns: Sequence[tuple[str, str, str]],
    config: SummaryConfig,
    partial_dir: Path,
) -> pl.LazyFrame:
    partials = _sink_partials(
        event_parts,
        partial_dir,
        lambda path: _code_occurrences(
            _partition_events(path, split_parts, validate_splits=False).join(
                rare_keys, on=list(count_keys), how="semi", nulls_equal=True
            ),
            scope,
            split_columns,
        ),
    )
    count_columns = [*_COUNT_COLUMNS, *_split_count_names(split_columns)]
    result = _sum_counts(partials, scope, count_columns)
    result = result.filter(pl.col("subject_count") >= config.min_subjects)
    if split_columns:
        result = _mask_split_counts(result, split_columns, config.min_split_subjects)

    values = [
        pl.lit(config.rare_code_label, dtype=dtype).alias(name)
        if name == "code"
        else pl.lit(None, dtype=dtype).alias(name)
        for name, dtype in metadata_columns.items()
    ]
    return _round_counts(
        result.with_columns(*values, pl.lit(True).alias("is_masked")),
        config.round_counts_to,
        count_columns,
    )


def _round_counts(
    frame: pl.LazyFrame,
    multiple: int | None,
    columns: Sequence[str],
) -> pl.LazyFrame:
    if not multiple or multiple == 1:
        return frame
    return frame.with_columns(
        (((pl.col(name) + multiple // 2) // multiple) * multiple)
        .cast(pl.UInt64)
        .alias(name)
        for name in columns
    )


def _raise_if_any(frame: pl.LazyFrame, message: str) -> None:
    if frame.collect(engine="streaming").height:
        raise ValueError(message)
