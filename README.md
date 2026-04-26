# spark-sizer

Estimate ideal Apache Spark configuration from a PySpark script and its input data sizes.

## Install

```bash
pip install spark-sizer
```

## Usage

### CLI

```bash
spark-sizer my_job.py \
  --data events:500 \
  --data users:0.5:cached \
  --nodes 10 --cores 16 --memory 64 \
  --output text
```

Output formats: `text` (default), `json`, `pyspark` (ready-to-paste SparkSession code).

### Python API

```python
from spark_sizer import SparkSizer, ClusterProfile, DataSource

sizer = SparkSizer()

report = sizer.size_from_file(
    "my_job.py",
    data_sources=[
        DataSource(name="events", size_gb=500.0),
        DataSource(name="users",  size_gb=0.5, is_cached=True),
    ],
    cluster=ClusterProfile(num_nodes=10, cores_per_node=16, memory_gb_per_node=64.0),
)

print(report.recommended_config.to_spark_conf())
print(report.warnings)
```

## What it analyses

spark-sizer parses the PySpark script with Python's `ast` module and detects:

| Detected pattern | Impact on sizing |
|---|---|
| `join` / `crossJoin` | Shuffle memory, partition count |
| `groupBy` / `distinct` / `sort` | Shuffle partition boost |
| `cache` / `persist` | Storage fraction increase |
| `repartition` | Explicit partition hint |
| `broadcast(...)` / `.hint("broadcast")` | Broadcast threshold tuning |
| Window functions | Shuffle memory |

## Recommended config keys

- `spark.executor.instances` / `cores` / `memory`
- `spark.driver.memory`
- `spark.sql.shuffle.partitions`
- `spark.default.parallelism`
- `spark.memory.fraction` / `storageFraction`
- `spark.sql.autoBroadcastJoinThreshold`
- `spark.sql.adaptive.*` (AQE settings)

## Development

```bash
pip install -e ".[dev]"
pytest
```
