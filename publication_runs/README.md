# publication_runs

Everything needed to rerun the benchmarks behind the results workbook. Databases: **Endee, Milvus, Qdrant, Redis, Vespa**
(every test runs all five unless its README says otherwise).
One folder per test. In each folder, `run.sh` is the only thing you start; its `README.md` lists every file in it.

## The tests

| Folder | What it measures | Databases | Start it with |
|---|---|---|---|
| `1_dense_data_types_1m` | Every data type of every database, 1M vectors | all 5 | `./run.sh <endee\|endee-search\|milvus\|qdrant\|redis\|vespa\|all>` |
| `2_speed_vs_recall` | Recall and speed at 8 search depths, 1M and 10M | all 5 (Milvus also as FLOAT16) | `./run.sh` |
| `3_filters_and_tuning` | Label and number-range filters, and search-depth tuning | all 5 | `./run.sh <1m\|10m\|tune-1m\|tune-10m>` |
| `4_equal_recall` | Filters at the same recall (0.95) | all 5 | `./run.sh <1m\|10m>` |
| `5_ram_and_disk` | Memory, load time and disk | all 5 | `./run.sh <1m\|10m>` |
| `6_machine_size` | 10M on 16 GB and 32 GB machines | all 5 | `./run.sh` |
| `7_hybrid_quora` | Hybrid search, Quora (522K documents) | all 5 | `./run.sh` |
| `8_hybrid_msmarco` | Hybrid search, MS MARCO (8.8M documents) | Endee, Milvus, Qdrant, Vespa (no Redis, as in the workbook) | `./run.sh` |

`setup/` prepares the machines, `engine/` holds the shared code the tests use (nothing to start there), `config.sh` holds all settings.

## What you need

| What | Where it comes from |
|---|---|
| This folder and the benchmark tool for the dense and filter tests | this repository (the Endee fork of VectorDBBench, branch `Endee_v2_precision_benchmark`) |
| The hybrid benchmark tool | cloned by `setup/1_client.sh` |
| Two machines in the same network: a **client** (where this folder is) and a **database server** | you; the results were measured on AWS (the database server is resized by tests 2 and 6, which need AWS permissions) |
| Docker and the four container databases | `setup/2_database_server.sh` |
| Endee (`ndd`) | **not included**: build it on the server so that `~/ndd/build/ndd` exists. The tests start and restart it themselves |
| Cohere 1M and 10M datasets | `setup/3_datasets.sh` (the 10M label and number-range filter files must also be present: `setup/check.sh` lists what is missing) |
| BEIR Quora and MS MARCO data | **not downloaded by a script**: put them in `~/data` as the hybrid tool's README describes |
| S3 backups of the 10M collections | `3_filters_and_tuning/backup_10m.sh` makes them after test 3 `10m` (the backups the results used are not public) |

## Set up once

```bash
cp config.local.example.sh config.local.sh   # fill in: database server IP, Redis password, Endee token (and AWS values for tests 2, 5, 6)
./setup/1_client.sh                          # Python environments
./setup/2_database_server.sh                 # Docker and the database setup on the server
./setup/3_datasets.sh 1M                     # datasets (3_datasets.sh 10M for the 10M tests)
./setup/check.sh                             # shows what is still missing; changes nothing
```

## Run

```bash
cd 1_dense_data_types_1m
nohup ./run.sh all > run.out 2>&1 &      # tests take hours: run them in the background
```

- **Order:** run test 3 first. Tests 2, 4 and 6 reuse the commands it records (`results/runs/filter_1m`, `results/runs/filter_10m`).
- **10M collections:** `./run.sh 10m` in test 3 creates them. Tests 2, 4, 5 and 6 then restore them from S3 backups instead of loading again. Back them up first with `3_filters_and_tuning/backup_10m.sh` (writes to `S3_BACKUP` in `config.sh`, under the names tests 2, 4, 5 and 6 read). Tried on small collections (all five databases) but not on the 10M ones.
- **Stopping and resuming:** every test continues where it stopped when you start it again; finished steps are skipped. To start over, delete its folder under `results/`.
- **Results:** everything is written to `results/` (not committed). Each test's README says where.
- **Instances are never stopped** unless you set `STOP_INSTANCES=1`. Tests 2 and 6 change the database server's instance type and change it back.
- **One test at a time:** each test stops the databases it does not use.
- **Endee** is called `ndd` in file and container names.

## What has been checked

The scripts are the ones the results were produced with; machine addresses, credentials and paths were replaced by settings in `config.sh`.
After that change they were checked on a live server: `setup/check.sh` and `setup/2_database_server.sh`; test 3 run for real on the 100K dataset for all five databases (load and label filters work; the number-range filter needs the 1M or 10M dataset, which has its ground-truth file); dry runs of tests 1 to 8.
**Not run end to end:** the full 1M and 10M runs, `setup/1_client.sh` and `setup/3_datasets.sh`. Before a long run, try the quick modes: `SMOKE=1 ./3_filters_and_tuning/run.sh 1m`, `DRY_RUN=1 ./2_speed_vs_recall/run.sh`, `DRY_RUN=1 ./4_equal_recall/run.sh 1m`, `./5_ram_and_disk/run.sh plan 1m`, `DRY_RUN=1 ./6_machine_size/run.sh`, `./7_hybrid_quora/run.sh --dry-run`.
