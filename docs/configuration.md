# Configuration

Configuration is optional and strict: misspelled sections or options fail
instead of silently weakening the privacy policy.

```yaml
summary:
  per_split: false
  split_columns: false
  partitions: 256
  numeric_stats: false
  numeric_ci_level: 0.95
  numeric_percentile: 0.05

privacy:
  min_subjects: 20
  min_split_subjects: 1
  rare_code_action: bucket
  rare_code_label: __RARE__
  round_counts_to: null

# Optional; set at most one Athena source, and/or a rules file.
enrichment:
  csv_dir: /vocabularies/athena
  # postgres: postgresql://postgres@localhost/omop
  parent_codes: true
  child_codes: false
  sibling_codes: false
  child_depth: 3
  # rules: rules.yaml            # sumeds-rules/0.1, relative to this file
  # ontology_source: null        # URL or directory; default: sumeds-ontologies
  # ontology_ref: v0.2.0         # release tag of sumeds-ontologies
  # offline: false
  # packs: true                  # false: rules use Athena only (needs csv_dir/postgres)
  # loinc_hierarchy: false       # true: LOINC Parts as parents of LOINC codes
```

## Summary options

### `per_split`

Default: `false`.

When true, event rows are joined to `metadata/subject_splits.parquet` and each
split becomes an independent release scope. Split values come from metadata,
not shard directory names. Missing or duplicate assignments fail the run.

### `split_columns`

Default: `false`.

When true, each code keeps its total `event_count` and `subject_count` and gains
pairs such as `event_count_train` and `subject_count_train`. Split names are
lowercased and non-word characters become underscores. Total code rows still
use `min_subjects`; split cells use the separate `min_split_subjects` threshold.

`per_split` and `split_columns` are mutually exclusive: the former is long
(row-per-split) output, while the latter is wide output with totals.

### `partitions`

Default: `256`. Must be a positive integer.

Event rows are temporarily partitioned by subject before exact code and
unique-subject counts are computed. This bounds aggregation state and keeps
subject counts additive across partitions. Increase the value if aggregation
still exhausts memory; decrease it to use fewer temporary files. The projected
temporary data can approach the size of the source event columns and is removed
on completion or ordinary errors.

Peak memory is set mostly by the number of Polars threads, each of which
decodes a source row group at a time, not by `partitions`. On a machine with
little memory, set `POLARS_MAX_THREADS`: with 2 threads, full eICU (1 billion
numeric values) and HiRID summarize with medians and percentiles in under
2 GB; with 8 threads, partitioning HiRID alone peaks at 7 GB.

### `numeric_stats`

Default: `false` (no numeric columns).

Summarizes each released code's `numeric_value`. `true` (or `default`)
releases `mean`, `median`, `std`, `ci` and `percentiles`; `all` adds `min` and
`max`. Or give a list chosen from `min`, `max`, `mean` (alias `avg`), `median`,
`std`, `ci`, and `percentiles`. Output columns are `numeric_count` plus
`numeric_<stat>`; `ci` adds `numeric_ci_lower` and `numeric_ci_upper`, and
`percentiles` adds `numeric_p_lower` and `numeric_p_upper`. Columns follow that
canonical order regardless of the order given.

!!! warning "`min` and `max` release individual measurements"
    `numeric_min` and `numeric_max` are each one subject's most extreme
    value: the heaviest patient's weight, the highest lab result. `min_subjects`
    does not protect them, since it only requires other subjects to have
    values too, and an extreme value can identify a person. They are therefore
    left out of `true`, and a summary that releases them prints a warning.
    Use `percentiles` for the range of a code's values; release `min` and
    `max` only after reviewing the extremes of every released code.

- Null, NaN, and infinite values are ignored. Shards without the optional
  `numeric_value` column contribute no values.
- `std` is the sample standard deviation (n − 1); `ci` is the
  normal-approximation interval `mean ± z · std / √n`.
- `percentiles` are the `numeric_percentile` and `1 − numeric_percentile`
  quantiles, linearly interpolated (the 5th and 95th by default). Each bound
  is released only when at least `min_subjects` distinct subjects have a value
  in the tail it bounds (at or below the lower bound, at or above the upper),
  so it never lies among the values of fewer people than that. A code needs
  roughly `min_subjects / numeric_percentile` subjects with values (400 for the
  defaults) before both bounds appear; raise `numeric_percentile` (for example
  to `0.25` for the quartiles) for smaller codes.
- Statistics are released only when at least `min_subjects` distinct subjects
  contribute values to that cell; otherwise every `numeric_*` column is null.
  The `__RARE__` bucket row never carries statistics. `numeric_count` is
  rounded with `round_counts_to`.
- With `per_split`, statistics are per split. With `split_columns`, they
  describe the total only.
- Count, min, max, mean, and std are merged exactly from the existing subject
  partitions. `median` and `percentiles` are exact (Polars' `linear`
  quantiles): each subject partition counts its occurrences of every distinct
  value, and the order statistics are then selected from those counts in two
  steps, first the range of nearby values holding each one, then the value.
  Memory is bounded by these counts, not by the values of the largest code.

### `numeric_ci_level`

Default: `0.95`. Must lie strictly between 0 and 1.

### `numeric_percentile`

Default: `0.05`. Must lie strictly between 0 and 0.5. `numeric_p_lower` is this
quantile and `numeric_p_upper` is `1 − numeric_percentile`.

## Privacy options

### `min_subjects`

Default: `20`. Must be a positive integer.

A code cell is common when at least this many distinct subjects contain it.
Thresholding by event count is intentionally not supported because repeated
events from one person do not provide anonymity. Setting this to `1`
effectively disables rarity masking and is suitable only for public or
synthetic data.

### `min_split_subjects`

Default: `1`. Must be a positive integer.

Controls split-column cells independently from total-code release. The default
shows all split counts, including zeros, for globally released code rows. Raise
it to suppress split cells with fewer subjects; both event and subject values
then become null. It does not affect long `per_split` output.

### `rare_code_action`

Default: `bucket`.

- `bucket` replaces rare cells with one sentinel row when the combined bucket
  itself meets `min_subjects`.
- `drop` omits rare cells.

Bucket mode performs a second projected data pass so its `subject_count` is the
true subject union. Per-code subject counts are never summed.

### `rare_code_label`

Default: `__RARE__`.

The sentinel for bucket mode. The run fails if the label already exists in code
metadata.

### `round_counts_to`

Default: `null` (exact counts).

A positive integer rounds released event and subject counts to the nearest
multiple after thresholding. Use `1` or `null` for exact counts.

## Enrichment options

Set at most one of `csv_dir` or `postgres` under `enrichment`, and/or `rules`
(a `sumeds-rules/0.1` file). With `rules` and no Athena source, rules are
validated against the public ontology packs only. Omitting the section
disables enrichment. Relative CSV directories are resolved relative to
the YAML file, after expanding `~`. CLI `--athena-csv` or `--athena-postgres`
replaces the YAML `csv_dir`/`postgres` source and keeps the YAML hierarchy
options.

`parent_codes` defaults to `true` and adds all ancestors through the root.
`child_codes` and `sibling_codes` default to `false`. When children are enabled,
`child_depth` limits descendant levels and defaults to `3` (allowed range
`1`–`100`). `exclude_self_parent_code` defaults to `false`: enrichment never
removes existing metadata unless you set it to `true`, which removes the parent
reference used to match the Athena concept itself. CLI equivalents are
`--[no-]parent-codes`, `--[no-]child-codes`, `--[no-]sibling-codes`,
`--[no-]exclude-self-parent-code`, and `--child-depth`. See
[How enrichment works](enrichment.md) for the process, hierarchy semantics
and output fields, and [Athena enrichment](athena.md) for the Athena sources.

`rules` (CLI `--rules`) is resolved relative to the YAML file, unless it is
the name an installed package registered its rules under (see
[Registering rules in a package](rules.md#registering-rules-in-a-package)).
`ontology_source` (CLI `--ontology-source`; default: the
`SUMEDS_ONTOLOGY_SOURCE` environment variable, else the
`rvandewater/sumeds-ontologies` GitHub repository) is an `http(s)://` or
`file://` URL or a directory (relative paths are resolved against the YAML
file). `ontology_ref` (CLI `--ontology-ref`, default: the pinned release tag,
`v0.2.0`) selects the release of the default GitHub source; a ref that is not
a release tag or full commit sha prints a warning. `offline`
(CLI `--[no-]offline`, default `false`) uses only cached or local packs.
`packs` (CLI `--[no-]packs`, default `true`) set to `false` fetches no packs
or crosswalk tables, so rules validate against the Athena source only and
crosswalk rules are skipped; it needs `csv_dir` or `postgres`.
`loinc_hierarchy` (CLI `--[no-]loinc-hierarchy`, default `false`) adds the
LOINC Parts of the LOINC multiaxial hierarchy as parents of LOINC codes looked
up in the LOINC pack; it needs `rules` and `packs: true`, and is rejected
otherwise. See
[Rules and ontology packs](rules.md) and
[Athena only](athena.md#athena-only-no-packs).

## Precedence

```text
CLI option > YAML value > package default
```

For example, this keeps every YAML option except the threshold:

```bash
uv run suMEDS /data/MEDS -o summary.parquet \
  -c summary.yaml --min-subjects 30
```
