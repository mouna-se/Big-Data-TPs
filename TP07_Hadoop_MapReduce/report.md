# TP07 — Hadoop MapReduce Report

## 1. Difference Between HDFS, YARN, and MapReduce

Hadoop consists of three main components:

- **HDFS (Hadoop Distributed File System):** Stores large datasets across multiple machines in a distributed manner. It is responsible for data storage.
- **YARN (Yet Another Resource Negotiator):** Manages cluster resources and schedules applications. It allocates resources such as memory and CPU to different tasks.
- **MapReduce:** Processes data in parallel using Map and Reduce phases. It executes the computation.

In summary:
- HDFS stores data.
- YARN manages resources and schedules jobs.
- MapReduce executes data processing.

## 2. Complete Data Flow from HDFS to MapReduce Output

The processing workflow follows these steps:

1. The input file is stored in HDFS.
2. InputFormat divides the input into logical input splits.
3. RecordReader converts the input split into key-value records.
4. The Mapper processes each record and generates intermediate key-value pairs.
5. The optional Combiner performs local aggregation.
6. The Partitioner determines which Reducer receives each key.
7. Shuffle transfers intermediate data to the appropriate Reducers.
8. Sort groups and sorts intermediate keys.
9. The Reducer processes each key and its values.
10. The final output is written to HDFS.

The general workflow is:

HDFS Input → InputFormat → RecordReader → Mapper → Combiner (optional) → Partitioner → Shuffle and Sort → Reducer → HDFS Output.

## 3. Input and Output Key-Value Types in Hadoop Streaming

In this lab, Hadoop Streaming passes input records to the Python Mapper through standard input.

The input key is the byte offset of the line, represented by Hadoop as a Text-compatible key in Streaming. The input value is the line content, represented as Text.

The Python Mapper reads the input line from `sys.stdin`.

For WordCount, the Mapper emits intermediate pairs such as:

```text
hadoop    1
mapreduce 1
data      1
```

The key is the word, and the value is the count `1`.

The Reducer receives the grouped values for each word and calculates the total frequency.

## 4. Shuffle and Sort

Shuffle transfers intermediate Mapper outputs to the Reducers. Sort groups records with the same key and arranges the keys before the Reduce phase.

All values belonging to the same key must reach the same Reducer because that Reducer is responsible for calculating the final result for that key.

If values for the same key are distributed across different Reducers, each Reducer may calculate only a partial result, producing incorrect or incomplete global aggregation unless an additional aggregation stage is used.

## 5. Role of a Partitioner

The Partitioner determines which Reducer receives each intermediate key-value pair.

Its main responsibility is to guarantee that all records with the same key are sent to the same Reducer.

If a custom Partitioner sends the same key to multiple Reducers, the final aggregation may be split across multiple output files. This can lead to incorrect totals when the outputs are treated as final results.

## 6. Why Can a Combiner Reduce Network Traffic?

A Combiner performs local aggregation on Mapper output before intermediate data is transferred through the network.

For example, instead of sending several records:

```text
Computer Science  1
Computer Science  1
Computer Science  1
```

a Combiner can produce:

```text
Computer Science  3
```

This reduces the amount of intermediate data transferred during Shuffle.

A Combiner is safe when the operation is associative and commutative, such as integer addition.

For example:

- Addition: safe.
- Minimum and maximum: safe.
- Average: not directly safe when averaging partial averages without keeping additional counts.

Hadoop may execute a Combiner zero, one, or multiple times, so correctness must not depend on its execution.

## 7. Comparison Between One Reducer, Two Reducers, and Map-only Jobs

### One Reducer

A single Reducer receives all grouped keys and produces the final aggregated results. It is simple and creates one reducer output file.

In the department aggregation experiment, the output was:

```text
Computer Science    3
Mathematics         3
Physics             3
```

### Two Reducers

Two Reducers divide the intermediate keys between two tasks. This can allow parallel processing and produce multiple output part files.

The final department counts should remain the same as the one-reducer result because each key is still assigned to one Reducer.

### Map-only Job

A map-only job runs the Mapper without a Reduce phase. It is useful when records only need to be filtered or transformed.

In this lab, the map-only job was used to identify late check-ins. It did not perform a global aggregation.

## 8. Why Does Hadoop Reject an Existing Output Directory?

Hadoop rejects an existing output directory to prevent accidental overwriting or mixing of old and new results.

Each MapReduce job is expected to write its output into a new directory.

Before rerunning a job, the previous output directory must be removed or a different output path must be selected.

Example:

```bash
hdfs dfs -rm -r /user/$USER/tp07/department-counts-r2
```

## 9. Relationship Between Input Splits and Mapper Tasks

The number of input splits determines the number of Mapper tasks created for a MapReduce job.

In general, one Mapper task is created for each input split.

However, one Mapper is not necessarily created for each file. A large file can be divided into multiple input splits and processed by several Mappers. Multiple small files may also be processed using separate splits, depending on the InputFormat and file configuration.

The number of Mappers therefore depends mainly on input splits, not simply on the number of files.

## 10. Comparison Between TP06 Spark Structured Streaming and TP07 Hadoop MapReduce

TP06 and TP07 use different processing models.

### TP06 — Spark Structured Streaming

Spark Structured Streaming processes continuously arriving data. In our campus scenario, events are received from Kafka.

It supports near-real-time processing and stateful operations such as aggregations over streaming data. It is suitable for monitoring events and generating timely alerts.

### TP07 — Hadoop MapReduce

Hadoop MapReduce uses a batch-processing model. In this practical work, CSV files are stored in HDFS and processed as finite datasets.

The Mapper and Reducer tasks process the stored records and write the final results to HDFS. This model is suitable for large historical datasets and scheduled batch analysis.

### Main Differences

| Aspect | TP06 Spark Structured Streaming | TP07 Hadoop MapReduce |
|---|---|---|
| Processing model | Streaming | Batch |
| Input source | Kafka | CSV files in HDFS |
| Latency | Low / near real-time | Higher; job-based |
| State | Supports stateful streaming operations | Usually processes each batch job independently |
| Main use case | Continuous monitoring and alerts | Large historical data analysis |

## 11. Choosing the Appropriate Solution

### (a) Continuous Campus Alerts

I would choose Spark Structured Streaming because it processes incoming events continuously and can generate alerts with low latency.

For example, the university can detect late check-ins shortly after the events arrive.

### (b) Nightly Analysis of a Very Large Historical Dataset

I would choose Hadoop MapReduce because it is designed for distributed batch processing of large datasets stored in HDFS.

It is appropriate for scheduled analysis, aggregation, and reporting over historical campus records.

## 12. Problems Encountered and Solutions

### Problem 1 — Hadoop Streaming Input or Output Path Issues

During job execution, Hadoop reported that an input path did not exist or that an output directory already existed.

**Evidence:** Hadoop displayed an error indicating that the specified HDFS path could not be found or that the output directory already existed.

**Solution:**
- Verified the HDFS input directory using `hdfs dfs -ls`.
- Uploaded the required input file to HDFS.
- Removed only the previous experiment's output directory before rerunning the job.

### Problem 2 — Incorrect Department Distribution in the Large Dataset

The first synthetic dataset generation logic used the same index to select both event type and department. As a result, all generated check-in events were associated with the same department.

**Evidence:** The large department aggregation initially returned only:

```text
Computer Science    3333
```

**Solution:**
The department selection logic was changed to use a different index:

```python
department = departments[(i // 3) % 3]
```

This separates department selection from event type selection and distributes generated check-ins across the departments.

The final output should be verified from HDFS before reporting the final counts.

## 13. Results and Performance Observations

The following table summarizes the experiments. Exact input sizes, Mapper counts, and runtimes should be taken from the actual job output and YARN history rather than estimated.

| Experiment | Input | Reducers | Main observation |
|---|---|---:|---|
| WordCount | `wordcount.txt` (5 lines) | Standard reducer job | Counts the frequency of each word |
| Department aggregation | `campus_events.csv` (12 records) | 1 | Three check-ins per department |
| Event type aggregation | `campus_events.csv` (12 records) | 1 | 9 check-ins, 1 library entry, 2 course openings |
| Late check-ins | `campus_events.csv` (12 records) | 1 | Identifies check-ins strictly after 08:15 UTC |
| One vs. two reducers | `campus_events.csv` (12 records) | 1 and 2 | Compares reducer parallelism and output files |
| Combiner | `campus_events.csv` (12 records) | 1 | Tests local aggregation before Shuffle |
| Map-only | `campus_events.csv` (12 records) | 0 | Filters records without a Reduce phase |
| Large dataset | `campus_events_large.csv` (10,000 records) | 1 | Tests aggregation with a larger input |

### Performance Discussion

The number of input splits determines the number of Mapper tasks. The number of Reducers is configured separately.

Execution time depends on several factors:
- Input size.
- HDFS block size and input splits.
- Number of Mapper and Reducer tasks.
- Available CPU and memory resources.
- Task startup and scheduling overhead.
- Data transfer during Shuffle.

Increasing the number of Reducers does not always improve performance, especially for small datasets, because task startup and coordination introduce overhead.

Similarly, a Combiner can reduce network traffic when it performs valid local aggregation, but Hadoop is not required to execute it.

The large dataset experiment demonstrates how the same aggregation workflow can be applied to a larger input. A reliable performance comparison requires recording the actual execution times and task counts from Hadoop and YARN.

## 14. Conclusion

This practical work demonstrated how Hadoop HDFS stores input data, YARN manages resources, and MapReduce processes data using Mapper and Reducer tasks.

WordCount demonstrated basic key-value aggregation. Campus analytics demonstrated filtering and grouping of student events. The experiments with multiple Reducers, a Combiner, and map-only execution illustrated different MapReduce configurations.

Finally, YARN monitoring confirmed that the recorded MapReduce applications completed successfully. The practical work provided experience with distributed batch processing and its differences from the streaming workflow used in TP06.
