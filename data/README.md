# Local datasets

Raw data is excluded from Git. Place airline Parquet files in `data/airline/`.
The loader expects columns used by the workloads, including `ArrDelay`,
`DepDelay`, `Distance`, `TaxiOut`, and `AirTime`; consult `eval/workload.py`
for each workload's requirements.

To convert a locally obtained airline CSV, run from the repository root:

```sh
python convert_dataset.py --src archive/airline.csv.shuffle --out-dir data/airline --chunk 1000000
```

`archive/` is also excluded from Git. Obtain the dataset from its original
provider and verify its usage terms. Record its source, citation, schema,
file checksums, and row count before claiming reproduction of the paper.

Start MinIO, then upload either a subset or all available Parquet files:

```sh
docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
docker compose run --rm load-airline
```

The prefix defaults to `raw/airline_nN` for N loaded files. The saved paper
experiments refer to `raw/airline_n124`. Synthetic data can be generated with
the `datagen` Compose service; it represents a different experiment input.
