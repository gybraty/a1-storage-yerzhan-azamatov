# A1 — Distributed Storage Design (variant 4)

Yellow Taxi 2019, January–June · Q2 = `avg(total_amount)` · Q3 = 2019-02-04…2019-02-10 · 5,000 small files ·
compaction target 256 MB · question: *for Q3, is it better to partition by day, by month, or by year with sorting by date?*

## Files

```
docker-compose.yaml, config   HDFS (1 NameNode + 3 DataNodes), MinIO, Spark + Jupyter
task1_hdfs.sh                 task 1: blocks, replicas, DataNode failure
notebooks/01…04               data preparation and tasks 2–4
notebooks/common.py           variant parameters, Spark session, timing helpers
notebooks/timeline.py         chart of the DataNode failure
run_nb.sh                     runs a notebook without opening Jupyter
results/                      raw measurements, query plans, charts
report.pdf                    the report
```

## Requirements

Docker Desktop with Compose v2: 6 CPUs, about 20 GB RAM and at least 120 GB of disk for the VM
(the whole matrix with replication 2 takes about 100 GB). On Apple Silicon enable Rosetta: `apache/hadoop:3.4.1` is amd64-only.

## Reproduce from scratch

```bash
docker compose up -d
docker compose exec namenode hdfs dfsadmin -report | grep -E "Live|Dead"    # expect 3 live
./run_nb.sh 01_prepare_data
./task1_hdfs.sh
./run_nb.sh 02_write_matrix
docker compose restart datanode1 datanode2 datanode3                        # see the note on memory
./run_nb.sh 03_queries_partitioning
docker compose restart datanode1 datanode2 datanode3
./run_nb.sh 04_small_files
```

After each restart wait about 30 seconds until the NameNode sees three live nodes.
Notebooks can also be run in Jupyter (`docker compose logs spark | grep token`), one at a time.
Web interfaces: NameNode http://localhost:9870, MinIO http://localhost:9001, Spark http://localhost:4040 (while a notebook runs).

NameNode object counts for task 4 (`results/small_files_fsck.txt`):

```bash
docker compose exec namenode hdfs dfs -count /bench/small_files /bench/compacted
docker compose exec namenode hdfs fsck /bench/small_files | grep Total
docker compose exec namenode hdfs fsck /bench/compacted | grep Total
```

Failure timeline chart:

```bash
docker compose exec spark python work/timeline.py
```

## Notes

- **DataNode memory.** Under amd64 emulation the native memory of a DataNode keeps growing (6.6 GB after two hours with a 1 GB heap),
  and Docker may kill it in the middle of a measurement. A restart frees the memory and keeps the data.
  Notebooks 03 and 04 call `check_cluster()` and stop if a node has died.
- **Do not recreate the containers** (`docker compose down`, or `up` after changing `config`): HDFS data lives inside them.
- **Version check.** If a newer Spark image bundles another Hadoop, `get_spark` stops and prints the value to set in `common.py`.
