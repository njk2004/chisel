# Airline dataset

## Source and prepared format

- Source: [Airline on-time Performance Data](https://www.kaggle.com/datasets/bulter22/airline-data)
- Kaggle owner / dataset identifier: `bulter22/airline-data`
- License listed by Kaggle: **CC0: Public Domain**, checked on 30 November 2026
- Preparation used for the experiments: conversion of the source CSV into **124 Parquet files**
- Local directory: `data/airline/`
- Full-dataset MinIO prefix: `raw/airline_n124`

The 124-file count describes the experiment input reported by the project owner.
The source dataset version used for those runs has not been recorded here.
Neither the source CSV nor the converted files are bundled in this repository.

## Conversion

Download the source files from the linked Kaggle dataset and extract them locally.
The conversion script defaults to the source file `archive/airline.csv.shuffle`.
If the downloaded filename or location differs, supply its actual path with
`--src`. Run from the repository root:

```sh
python convert_dataset.py --src archive/airline.csv.shuffle --out-dir data/airline --chunk 1000000
```

Use an empty output directory for a new conversion. The script writes
`part_0000.parquet`, `part_0001.parquet`, and so on, with up to one million rows
per file. It reads using Latin-1 encoding, skips malformed CSV lines, and lets
pandas infer types per chunk. The resulting file count depends on the exact
source and parsing result; verify it rather than assuming every source version
produces 124 files. Pin the supplied pandas/PyArrow versions when reproducing
conversion behavior.

PowerShell file-count check:

```powershell
(Get-ChildItem data/airline -File -Filter *.parquet | Measure-Object).Count
```

Workloads require columns including `ArrDelay`, `DepDelay`, `Distance`, `TaxiOut`,
and `AirTime`; see `eval/workload.py` for each workload's requirements.

## Loading into MinIO

Start MinIO, then upload either ten files or all files:

```sh
docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
docker compose run --rm load-airline
```

The loader chooses `raw/airline_nN` for N loaded files by default. Verify the
input directory contains the intended 124 files before running experiments
against `raw/airline_n124`.

## Sharing the converted dataset

Keep the source link and converter in GitHub. To make the exact experiment
input easier to reproduce, the 124 converted files can additionally be shared
as a separately versioned Kaggle dataset with source attribution and the
applicable source license. No converted-dataset upload has been made or linked
as part of this cleanup.

A derived dataset description should include the original Kaggle link, exact
source version if known, conversion command, pandas/PyArrow versions, schema,
row count, 124-file count, compression settings, and per-file SHA-256 checksums.
Link the resulting Kaggle dataset and its version here once published.
