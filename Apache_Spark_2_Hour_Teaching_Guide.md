# Apache Spark 

# PART A 

## 1. What is Apache Spark? 

Apache Spark is a distributed data-processing engine. It divides data and computation across multiple partitions so work can execute in parallel across a cluster.

### Why was Spark needed?

MapReduce made large-scale distributed processing possible, but its traditional execution model materializes intermediate results between map and reduce phases, commonly through disk. Repeated disk I/O can make iterative and multi-step workloads expensive.

<!-- Spark provides:
- A general execution engine for batch and other workloads.
- In-memory caching when reuse makes it beneficial.
- A DAG-based execution model that can combine operations into stages.
- Higher-level APIs such as RDDs, DataFrames and SQL.
- A common engine used by several libraries. -->



<!-- ### MapReduce vs Spark

| Hadoop MapReduce | Apache Spark |
|---|---|
| Map and Reduce programming model | General DAG execution model |
| Intermediate output commonly written to disk | Can pipeline operations and cache reused data |
| More low-level programming for many tasks | RDD, DataFrame and SQL APIs |
| Suited to large batch processing | Batch and additional processing workloads |
| Iterative workloads can incur repeated I/O | Reused data can be cached | -->


### Spark ecosystem 

- **Spark Core:** execution, scheduling, memory, fault tolerance and RDD foundation.
- **Spark SQL:** structured processing through DataFrames and SQL.
- **Structured Streaming:** stream processing using the structured engine.
- **MLlib:** machine-learning utilities.
- **GraphX:** graph processing API (Scala-oriented).

![alt text](image.png)



## 4. Spark architecture 

![alt text](image-1.png)



# Apache Spark Architecture Components

* **Driver Program (The Brain):** This is the machine where your `main()` function runs. It contains the `SparkContext` (or `SparkSession` in newer versions), which acts as the master coordinator. It never processes the big data itself; instead, it converts your code into a DAG, splits it into small tasks, schedules them, and tracks their progress.
* **Cluster Manager (The Resource Allocator):** An external service (such as YARN, Kubernetes, or Spark's Standalone manager) that sits between the Driver and the Worker Nodes. Its only job is to allocate physical hardware resources (CPU cores and RAM) across the cluster to different applications.
* **Worker Nodes (The Muscle):** The physical or virtual servers in your cluster that do the actual heavy lifting of data processing.
* **Executor (The Worker Process):** A dedicated JVM process launched on a Worker Node specifically for your application. It stays alive for the entire duration of your Spark job. Each Executor holds two key things:
  * **Tasks:** Individual threads that execute your code on a single chunk (partition) of data.
  * **Cache:** A dedicated block of RAM used to store intermediate datasets in memory (connecting directly back to why Spark is so much faster than MapReduce).


## Step-by-Step Functioning

1. **Application Startup & Resource Request:** Submit Spark code; the Driver starts `SparkContext` and requests CPU/RAM from the Cluster Manager.
2. **Launching Executors:** The Cluster Manager finds available Worker Nodes and instructs them to spin up dedicated Executors.
3. **Direct Communication & Task Assignment:** Executors register directly with `SparkContext`; the Driver bypasses the Cluster Manager to send compiled code and assign Tasks directly to Executors.
4. **Parallel Execution & Caching:** Executors run multiple Tasks simultaneously on data partitions and store intermediate data in their local RAM Cache instead of disk.
5. **Data Shuffling (Worker-to-Worker):** For operations like joins or groupings, Executors transfer data directly to each other over the network without involving the Driver.
6. **Completion & Cleanup:** Executors send final results back to the Driver, which then instructs the Cluster Manager to shut down Executors and release resources.


# RDD – Resilient Distributed Datasets

---

## 1. What is an RDD?
A **Resilient Distributed Dataset (RDD)** is Apache Spark’s fundamental, low-level data abstraction. It is an **immutable, fault-tolerant, distributed collection of objects** split into partitions across cluster nodes that can be processed in parallel.

Ex - stack of papers

---

## 2. RDD Characteristics
* **In-Memory Computation:** Stores intermediate results in RAM instead of writing to disk after every step.
* **Immutable:** Cannot be modified once created; every transformation returns a new RDD.
* **Lazy Evaluated:** Transformations are only executed when an action is called.
* **Fault-Tolerant:** Automatically recovers lost partitions using its lineage graph (DAG).
* **Partitioned:** Automatically split into logical chunks distributed across worker nodes for parallel execution.

---

## 3. Creating RDDs
There are three ways to create an RDD:

1. **Parallelizing an existing collection:**
   ```python
   rdd = sc.parallelize([1, 2, 3, 4, 5])
   ```
2. **Loading from external storage (Local FS, HDFS, S3):**
   ```python
   rdd = sc.textFile("data.txt")
   ```
3. **Transforming an existing RDD:**
   ```python
   rdd2 = rdd.map(lambda x: x * 2)
   ```

---

## 4. RDD Partitions
A **partition** is a logical chunk of data residing on a single node in the cluster.
* **Unit of Parallelism:** Spark runs **1 task per partition**.
* **Default Count:** Matches available CPU cores (for `parallelize`) or HDFS block count (for `textFile`).
* **Controlling Partitions:**
  * `rdd.getNumPartitions()` — returns current partition count.
  * `rdd.repartition(n)` — increases or decreases partitions (triggers a **full shuffle**).
  * `rdd.coalesce(n)` — decreases partitions without a full shuffle (faster for reducing).

---

## 5. RDD Transformations
Transformations are **lazy** operations that take an RDD and return a **new RDD**.

| Transformation | Behavior | Example |
| :--- | :--- | :--- |
| `map(func)` | Applies `func` to each element (**1-to-1**). | `rdd.map(lambda x: x * 2)` |
| `flatMap(func)` | Applies `func` and flattens the result (**1-to-many**). | `rdd.flatMap(lambda line: line.split(" "))` |
| `filter(func)` | Keeps elements where `func` returns `True`. | `rdd.filter(lambda x: x > 10)` |
| `distinct()` | Removes duplicate elements (triggers shuffle). | `rdd.distinct()` |
| `union(other)` | Combines two RDDs; keeps duplicates (no shuffle). | `rdd1.union(rdd2)` |
| `reduceByKey(func)` | Aggregates values per key using `func`; combines locally before shuffling (**efficient**). | `pair_rdd.reduceByKey(lambda a, b: a + b)` |
| `groupByKey()` | Groups all values for each key into an iterable; shuffles **all** data over the network (**expensive**). | `pair_rdd.groupByKey()` |
| `sortByKey()` | Sorts a Pair RDD by key (`ascending=True` by default; triggers shuffle). | `pair_rdd.sortByKey(False)` |

---

## 6. RDD Actions
Actions trigger the execution of the DAG and **return a result to the driver** or write data to external storage.

| Action | Behavior | Example |
| :--- | :--- | :--- |
| `collect()` | Returns all elements to the driver as a list (avoid on large RDDs—causes OOM). | `rdd.collect()` |
| `count()` | Returns the total number of elements. | `rdd.count()` |
| `first()` | Returns the first element. | `rdd.first()` |
| `take(n)` | Returns the first `n` elements as a list. | `rdd.take(5)` |
| `reduce(func)` | Aggregates all elements into a single value using a commutative/associative function. | `rdd.reduce(lambda a, b: a + b)` |

---

## 7. Lazy Evaluation
Spark does not execute transformations immediately when they are called. Instead, it records them as a **DAG (Directed Acyclic Graph)** of operations. Computation only begins when an **Action** is triggered.

**Why it matters:**
* **Optimization:** Spark pipelines narrow transformations into a single stage and avoids unnecessary intermediate passes.
* **Efficiency:** Skips unused data (e.g., `first()` only computes what is needed for the first record).
* **Lower I/O:** Minimizes memory usage and disk writes.

---

## 8. Narrow vs. Wide Transformations

| Feature | Narrow Transformation | Wide Transformation |
| :--- | :--- | :--- |
| **Partition Dependency** | Each parent partition feeds **at most one** child partition. | Multiple child partitions depend on a **single** parent partition. |
| **Data Shuffle** | No shuffle (stays on the same node). | Triggers **shuffle** (network transfer + disk I/O). |
| **Stage Boundary** | Pipelined within the same stage. | Creates a new stage boundary in the DAG. |
| **Performance** | Fast. | Slower due to serialization and network overhead. |
| **Examples** | `map()`, `flatMap()`, `filter()`, `union()` | `reduceByKey()`, `groupByKey()`, `distinct()`, `sortByKey()` |

---

## 9. RDD Lineage and Fault Tolerance
* **RDD Lineage:** A logical graph (DAG) recording the exact sequence of transformations used to build an RDD from its source. Inspect it with `rdd.toDebugString()`.
* **Fault Tolerance:** Instead of replicating raw data across nodes, Spark uses the lineage graph to **recompute only the lost partitions** from their parent RDDs if a worker node fails.
  * *Narrow failure:* Fast, recomputes only the missing partition.
  * *Wide failure:* May require recomputing multiple parent partitions unless checkpointed or persisted.

---

## 10. Cache and Persist
By default, an RDD is recomputed from scratch every time an action is called on it. Caching/persisting stores it so repeated actions reuse the computed data.

* `rdd.cache()` — Shorthand for `rdd.persist(StorageLevel.MEMORY_ONLY)`.
* `rdd.persist(storageLevel)` — Allows choosing where and how data is stored:
  * `MEMORY_ONLY` (default)
  * `MEMORY_AND_DISK` (spills to disk if RAM is full)
  * `DISK_ONLY`
  * `MEMORY_ONLY_SER` (serialized to save RAM, higher CPU cost)
  * `MEMORY_AND_DISK_2` (replicated on 2 nodes)
* `rdd.unpersist()` — Manually removes the RDD from cache to free memory.

*(Both `cache()` and `persist()` are lazy; data is stored when the first action runs.)*

---




## DataFrames and Spark SQL (45–95 min)

### What is a DataFrame?

A DataFrame is an immutable, distributed collection of rows organized into named columns with a schema. It resembles a table, but represents a distributed computation and logical query plan rather than a local in-memory table.

### Why DataFrames after RDDs?

RDD transformations often contain arbitrary user functions that Spark cannot inspect deeply. DataFrame and SQL operations express structured intent—columns, filters, joins and aggregations—so Spark SQL can analyze and optimize them.

### Schema

A schema describes column names, data types and nullability. For stable pipelines, prefer an explicit schema when the data contract is known. It documents expectations and avoids relying on sample-based inference.

### Common DataFrame operations

| Requirement | API |
|---|---|
| Choose columns | `select()` |
| Filter rows | `filter()` / `where()` |
| Add or replace a column | `withColumn()` |
| Remove a column | `drop()` |
| Remove duplicate rows | `distinct()` / `dropDuplicates()` |
| Sort | `orderBy()` |
| Group and aggregate | `groupBy().agg()` |
| Join datasets | `join()` |
| Display sample | `show()` |
| Inspect schema | `printSchema()` |

DataFrame transformations are immutable: assign the returned DataFrame if you need to use it.

### Null handling

- `isNull()` / `isNotNull()` test missing values.
- `fillna()` replaces nulls.
- `dropna()` removes rows according to null-handling rules.
- Null is not the same as an empty string or zero. Choose replacements based on the meaning of each column.

### Aggregations and joins

Common aggregations: `count`, `sum`, `avg`, `min`, `max`.

Join types:
- **inner:** matching rows from both sides.
- **left:** all left rows, plus matching right rows.
- **right:** all right rows, plus matching left rows.
- **full:** all rows from both sides, matching where possible.
- **left_semi:** left rows that have a match.
- **left_anti:** left rows without a match.

A join often requires data redistribution unless Spark can use existing partitioning or a broadcast strategy.

### Spark SQL

DataFrame and SQL APIs use the same Spark SQL engine.

```python
df.createOrReplaceTempView("sales")
spark.sql("""
    SELECT region, SUM(amount) AS revenue
    FROM sales
    GROUP BY region
""")
```

A temporary view registers a logical name for the DataFrame within the Spark session. It does not necessarily write a physical table to storage.

### Window functions

Window functions calculate values across a related set of rows without collapsing each group into one row.

- `row_number`: unique sequential number within each window.
- `rank`: ranking with gaps after ties.
- `dense_rank`: ranking without gaps after ties.
- `lag` / `lead`: access a previous / following row.

Use `partitionBy` to define groups and `orderBy` to define ordering. A common use case is selecting the latest order per customer.

## 7. Performance essentials (95–115 min)

### Catalyst Optimizer

Catalyst is Spark SQL's framework for analyzing and optimizing structured query plans.

```text
DataFrame API / SQL
        ↓
Unresolved logical plan
        ↓
Analysis and name resolution
        ↓
Optimized logical plan
        ↓
Physical planning
        ↓
Execution by Spark
```

- **Analyzer:** resolves table names, columns, functions and types.
- **Logical optimizer:** applies semantics-preserving rules such as constant folding, predicate pushdown and projection pruning.
- **Physical planner:** chooses executable operators and strategies such as join algorithms.
- **AQE:** can revise parts of the plan during execution using runtime statistics.

### Common optimization concepts

1. **Predicate pushdown:** move supported filters closer to the data source so fewer rows need to be read or processed.
2. **Projection/column pruning:** read or carry only columns required by the query.
3. **Partition pruning:** skip directory/table partitions using partition-column filters.
4. **Broadcast join:** send a safely small table to executors so the large side does not need the same shuffle as a shuffle-based join. Do not broadcast a large table blindly.
5. **Repartition:** reshuffle data to change partition count or distribution; can increase or decrease partitions and incurs shuffle.
6. **Coalesce:** commonly reduce partition count with less data movement; it does not generally rebalance data like repartition.
7. **Cache/Persist:** reuse an expensive intermediate result when it is used more than once.
8. **AQE:** runtime optimization that can coalesce small shuffle partitions, change some join strategies and mitigate certain skewed partitions.

