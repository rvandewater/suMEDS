# suMEDS

[![PyPI - Version](https://img.shields.io/pypi/v/suMEDS)](https://pypi.org/project/suMEDS/)
[![codecov](https://codecov.io/gh/rvandewater/suMEDS/graph/badge.svg?token=RW6JXHNT0W)](https://codecov.io/gh/rvandewater/suMEDS)
[![tests](https://github.com/rvandewater/suMEDS/actions/workflows/tests.yaml/badge.svg)](https://github.com/rvandewater/suMEDS/actions/workflows/tests.yml)
[![code-quality](https://github.com/rvandewater/suMEDS/actions/workflows/code-quality.yaml/badge.svg)](https://github.com/rvandewater/suMEDS/actions/workflows/code-quality-main.yaml)
[![Python Version](https://img.shields.io/pypi/pyversions/suMEDS.svg)](https://pypi.python.org/pypi/suMEDS/)
[![license](https://img.shields.io/badge/License-MIT-green.svg?labelColor=gray)](https://github.com/rvandewater/suMEDS#license)
[![PRs](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/rvandewater/suMEDS/pulls)
[![contributors](https://img.shields.io/github/contributors/rvandewater/suMEDS.svg)](https://github.com/rvandewater/suMEDS/graphs/contributors)
[![DOI](https://zenodo.org/badge/1307476724.svg)](https://doi.org/10.5281/zenodo.21647050)
[![MEDS v0.4](https://img.shields.io/badge/MEDS-0.4-blue)](https://medical-event-data-standard.github.io/)

`suMEDS` (pronounced "summed-s", past tense of "sum" + s) creates a compact code catalog for performing tasks
[Medical Event Data Standard (MEDS)](https://github.com/Medical-Event-Data-Standard/meds)
datasets. MEDS data should be "summed" in this way in a storage-efficient format, without the need to access the full dataset.


It can be seen as a form of "extended metadata," as we sometimes need more information than vanilla MEDS metadata provides, but don't want to expose our complete dataset (either because of privacy concerns, storage capacity, or token use efficiency for LLMs).
It joins canonical descriptions and configurable parent, child, and sibling
codes to event and unique-subject counts, then masks or removes rare codes
before writing Parquet, CSV, or JSON.

> [!WARNING]
> This package is in early development and is human-guided, but AI-agent-generated. It is not yet reviewed for production use. Please report issues and suggestions.
>


Polars scans, aggregations, joins, and writes stay lazy. This should mean that it could run with little resources on large MEDS datasets.

## Install and run
Normal install:

```bash
pip install sumeds
```

Datasets with more than 2³² rows require Polars' 64-bit runtime:

```bash
pip install "sumeds[rt64]"
```

### Development
```bash
uv sync
uv run suMEDS tests/resources/MIMICIV_DEMO/MEDS_cohort \
  --output code-summary.parquet \
  --min-subjects 20 \
  --split-columns
```

Or use YAML:

```yaml
summary:
  per_split: false
  split_columns: true
  partitions: 256
privacy:
  min_subjects: 20
  min_split_subjects: 1
  rare_code_action: bucket
  rare_code_label: __RARE__
  round_counts_to: 5
```

```bash
uv run suMEDS /path/to/MEDS -o summary.parquet -c examples/summary.yaml
# The suffix selects CSV or JSON instead:
uv run suMEDS /path/to/MEDS -o summary.json -c examples/summary.yaml
```

CLI flags override YAML. The defaults bucket codes seen in fewer than 20 unique
subjects and retain exact counts.

Optionally fill missing descriptions, all ancestors, OMOP concept IDs, domains,
and standard-concept markers from OHDSI Athena. `--athena-csv` (or
`--vocabulary`) takes an Athena download or an OMOP export's vocabulary tables,
as Parquet or CSV files or folders of shards ([lookup
rule](docs/athena.md#omop-vocabulary-tables)). Child and sibling expansion
are opt-in:

```bash
uv run suMEDS /path/to/MEDS -o summary.parquet \
  --athena-csv /path/to/athena --child-codes --child-depth 3 --sibling-codes
# Or use PostgreSQL through the installed psql client:
uv run suMEDS /path/to/MEDS -o summary.parquet \
  --athena-postgres postgresql://postgres@localhost/omop
```

Standalone enrichment avoids rescanning event data:

```bash
uv run suMEDS-enrich metadata/codes.parquet -o codes-enriched.parquet \
  --athena-csv /path/to/athena
```

The standalone command shows phase progress and reports Athena matches and
before/after metadata coverage. Pass the input as `-o` to enrich it in place,
for example a MEDS dataset's `metadata/codes.parquet`; the input is replaced only
once the enriched table is complete.

The `VOCABULARY//CODE//...`, `VOCABULARY//VOCABULARY_VERSION//CODE` and
OMOP-style `VOCABULARY/CODE` layouts are resolved, and so is a code's first
existing parent reference (`ICD9CM/428.0`). Every existing parent reference
gets its name and its ancestors. See
[How enrichment works](docs/enrichment.md) for the steps and a worked example,
and [Athena enrichment](docs/athena.md) for what is read from Athena, how ICD
parents are added, and how Athena compares with the packs.

### Rules and public ontology packs

Without Athena, or in addition to it, a `sumeds-rules/0.1` file maps dataset
codes to vocabulary codes and adds parents that exist in the same table:

```yaml
schema: sumeds-rules/0.1
ontology:
  - id: icd10cm-diagnoses
    pattern: '^DIAGNOSIS//ICD//10//(?P<code>[A-Z][0-9][0-9A-Z][0-9A-Z]{0,4})$'
    vocabulary: ICD10CM
    normalize: [{pattern: '^(...)(.+)$', replace: '\1.\2'}]
    validate: pack            # pack | athena | none
crosswalk:
  - id: nwicu-lab-loinc
    pattern: '^LAB//(?P<key>[0-9]+)//'
    table: nwicu/loinc_parents
    key_column: itemid
    code_column: loinc_code
    vocabulary: LOINC
hierarchy:
  - {id: eicu-diagnosis-paths, pattern: '^(?P<prefix>DIAGNOSIS//)(?P<path>.+)$', group: path, separator: '|'}
  - {id: icd-prefix, pattern: '^(?P<p>DIAGNOSIS//ICD10_CN//)(?P<code>.+)$', group: code, mode: prefix, ignore: '.'}
  - {id: ontology-parents-in-dataset, from_ontology: true}
```

```bash
uv run suMEDS-enrich metadata/codes.parquet -o codes-enriched.parquet --rules rules.yaml
```

An ETL package can register its rules file under its MEDS-Extract spec name
(entry-point group `sumeds.rules`), so `--rules MC-MED` finds it. With
MEDS-Extract 0.8.1 or later, its spec can declare the `sumeds_enrich` stage,
and then `meds-extract-run` alone runs the ETL and enriches its metadata in
place:

```yaml
etl:
  post_stages:
    - sumeds_enrich: {rules: MC-MED}
```

```bash
meds-extract-run spec=MC-MED output_dir=/data/mc_med_meds do_download=false input_dir=/data/mc-med
```

For other specs, `suMEDS-extract` runs the ETL and the enrichment in one
command, with options for `suMEDS-enrich` after a `--`:

```bash
suMEDS-extract spec=MC-MED output_dir=/data/mc_med_meds do_download=false input_dir=/data/mc-med
```

The output's `metadata/dataset.json` then records the enrichment under
`sumeds_enrichment`: its `status` (`complete`, `partial` or `failed`), the
suMEDS version, the rules and their sha256, the pack release, whether Athena
was used, the options, the `sources` (`athena`, `rules`, `packs`) each with its
own status (and error, if it failed), and the coverage before and after. A partial record adds
the `retry` command that completes it, and the record that completes it keeps
the partial runs in `history`. Recorded errors name no local paths: the cache,
the dataset root, the Athena download and the home directory become
placeholders such as `<CACHE_DIR>` and `<MEDS_ROOT>`.

A failed enrichment (for example rules that cannot be read, or packs that
cannot be downloaded and no Athena source) does not fail the ETL:
`codes.parquet` is left as it was, the failure is recorded, and
`suMEDS-enrich /data/mc_med_meds` enriches it later with the recorded rules
and options. With an Athena source, such as an OMOP dataset's own vocabulary,
packs that cannot be read (a compute node without internet access, an
`--offline` run with an empty cache) leave a partial enrichment instead: the
codes are enriched from Athena and the rules, and the same command adds the
packs later. See
[Registering rules in a package](docs/rules.md#registering-rules-in-a-package),
[Enrich inside a MEDS-Extract ETL](docs/usage.md#enrich-inside-a-meds-extract-etl),
[Offline builds](docs/usage.md#offline-builds-and-completing-enrichment-later), and
[Recorded in dataset.json](docs/enrichment.md#recorded-in-datasetjson).

Codes are validated against ontology packs kept in a separately versioned
data repository, [`sumeds-ontologies`](https://github.com/rvandewater/sumeds-ontologies). suMEDS fetches them shard by shard
on demand from a pinned release tag (default `v0.2.0`, with the sha256 of its
index pinned in suMEDS), verifies every file, and caches it; `--offline`,
`--prefetch` (fill the cache on a machine with internet access for compute
nodes without it) and `--ontology-source` (a mirror, or packs you rebuilt
yourself from the official sources) are supported. Release `v0.2.0` holds ICD-10-CM and ICD-10-PCS (FY2016
to FY2027), ICD-9-CM and ICD-9 procedures (v32), which CDC/NCHS and CMS publish
without a license agreement (ICD-10-CM and ICD-9-CM adapt WHO classifications,
and WHO keeps the copyright in content taken from them), and LOINC 2.83 with
its multiaxial hierarchy under the [LOINC license](https://github.com/rvandewater/sumeds-ontologies/blob/v0.2.0/ontologies/LOINC/2.83/LoincLicense_5.8.txt).
Dataset crosswalk tables (for example lab item ids to LOINC) live there as well.
Every added parent comes with its name in `parent_names`, as the LOINC license
asks for LOINC codes; LOINC Parts as parents are opt-in (`--loinc-hierarchy`).
With an Athena download, `--no-packs` validates rule codes against Athena only.
See [Rules and ontology packs](docs/rules.md).
Vocabularies that may not be redistributed or whose terms are unknown (SNOMED
CT, CPT4, WHO ICD-10, ATC, ...) are validated only through your own Athena
download.

This material contains content from LOINC (http://loinc.org). LOINC is
copyright © Regenstrief Institute, Inc. and the Logical Observation
Identifiers Names and Codes (LOINC) Committee and is available at no cost under
the license at http://loinc.org/license. LOINC® is a registered United States
trademark of Regenstrief Institute, Inc.

### Unit spellings (UCUM)

MEDS ETLs write units as their sources spell them (`mg/dl`, `mg/dL`, `MG/DL`).
The `sumeds_normalize_units` post-stage (or `suMEDS-normalize-units`) rewrites
the `unit` column of `metadata/codes.parquet` as canonical, case-sensitive
[UCUM](https://ucum.org/ucum) codes from one shared table, keeping each recorded
spelling in `unit_source_value`. Codes are not changed. ETLs run it after
`sumeds_link_unit_siblings` and before `sumeds_enrich`:

```yaml
etl:
  post_stages:
    - sumeds_link_unit_siblings
    - sumeds_normalize_units
    - sumeds_enrich: {rules: <dataset>}
```

A spelling is rewritten only when every part of it is known (`mcg/kg/min` is
`ug/kg/min`, `°C` is `Cel`, `K/uL` is `10*9/L`); unknown spellings are kept and
listed in the log. Case carries meaning (`G/l` is `10*9/L`, `g/l` is `g/L`), and
words that do not say which unit they mean become annotations (`units` is
`{units}`, `dose` is `{dose}`). `sumeds.to_ucum(spelling)` gives the mapping
itself. See [Unit spellings](docs/units.md).

### Unit siblings

Where an ETL puts the unit in the code because an item has several units
(`LAB//<item>//mg/dL`, `LAB//<item>//mmol/L`; MEDS-Extract writes one `unit`
per code), the `sumeds_link_unit_siblings` post-stage (or
`suMEDS-link-unit-siblings`) gives each such code the code without its unit
(`LAB//<item>`) as a parent in `parent_codes`, and that stem a row of its own:
the description and parents its siblings share, and no unit. A code ending in
`UNK` (an unrecorded unit) joins its item's siblings. With
`link_single_units: true`, every code that ends in its unit gets its stem, also
when its item has a single unit (for families whose codes always end in their
unit, such as interval starts and ends that pair by their unit-free stem).
`unknown_unit_prefixes` (with `link_single_units`) does the same for a lone
`UNK` code in the listed families (`INFUSION//START//<item>//UNK`), where `UNK`
stands for an unrecorded unit and not for an unknown value (`GENDER//UNK`).
Options cover how stem descriptions are chosen and units stated in
descriptions; it replaces the ETL-local `<dataset>_unit_metadata` stages. See
[Unit siblings](docs/unit_siblings.md).

### Testing an ETL that uses suMEDS

`sumeds.testing` writes a local ontology source in the published packs' layout
(`write_ontology_source`), so an ETL tests its enrichment offline, and reads
the output back. `sumeds.testing.contracts` holds the tests every such ETL
shares, as pytest base classes: `RulesContract` (the rules are packaged,
registered under the spec's name, load in suMEDS, and resolve the expected
codes; the spec runs the post-stages in order) and `EnrichmentContract` (the
enrichment only adds, records itself, soft-fails, can be retried, and fails
under `strict`). An ETL subclasses them and sets its rules name, packs and
expected parents. `UnitComponentContract` needs only the spec's name: it finds
every code whose last component is a unit and checks, with dftly, that the unit
is stripped, that a blank or missing one gives `UNK`, and that the `unit`
metadata stays the raw column. With `require_unit_in_code = True`, an ETL whose
every code has one unit by construction (MIMIC-IV, ALOTT, HiRID) also checks
that each event reading its unit from the row ends its code in that unit. See
[Testing an ETL](docs/testing.md).

## Python API

```python
from sumeds import EnrichmentConfig, SummaryConfig, summarize

path = summarize(
    "/path/to/MEDS",
    "code-summary.parquet",
    SummaryConfig(
        min_subjects=20,
        rare_code_action="bucket",
        enrichment=EnrichmentConfig(csv_dir="/path/to/athena"),
    ),
)
```

The output format is inferred from `.parquet`, `.csv`, or `.json` (with
`.jsonl`/`.ndjson` also supported). It preserves all code-metadata extension columns and adds
`event_count`, `subject_count`, `is_static`, and `is_masked`. `is_static` is true when every event of the
code has a null `time` (a static measurement such as sex), which cohort tools such as ACES only accept as
patient demographics; it is null for the rare-code bucket. `per_split=True` emits one row
per split. `split_columns=True` keeps the total row and adds columns such as
`event_count_train` and `subject_count_train` from `subject_splits.parquet`.
Set `min_split_subjects` above 1 to suppress rare split-level cells.
`numeric_stats=True` (CLI `--numeric-stats`) adds per-code `numeric_value`
statistics: count, mean, median, std, a confidence interval, and trimmed
percentiles (5th and 95th by default, each released only when `min_subjects`
subjects lie beyond it), or any subset such as `numeric_stats=["mean", "std"]`.
`min` and `max` are opt-in and print a warning: each is one subject's most
extreme measurement, which `min_subjects` does not protect.

## Documentation

```bash
uv run mkdocs serve
uv run mkdocs build --strict
```

See the [documentation site](docs/index.md) for the data flow, complete CLI and
YAML reference, output schema, Python API, and privacy limitations.

## Development

```bash
uv run pre-commit run --all-files
uv run pytest
uv run mkdocs build --strict
```

The included integration test uses `tests/resources/MIMICIV_DEMO/MEDS_cohort` when present.
