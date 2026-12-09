# TP07 — Practical Data Processing with Apache Hadoop MapReduce

##  Project Structure

```text
tp07-hadoop-mapreduce/
├── data/
│   ├── wordcount.txt
│   ├── campus_events.csv
│   └── campus_events_large.csv
├── src/
│   ├── wc_mapper.py
│   ├── wc_reducer.py
│   ├── campus_mapper.py
│   ├── campus_reducer.py
│   ├── late_mapper.py
│   └── identity_reducer.py
├── output/
├── screenshots/
├── generate_data.py
├── README.md
└── report.md
```

## Task 1 — Explore HDFS

Create the HDFS directories:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/input
hdfs dfs -mkdir -p /user/$USER/tp07/reference
```

List the directories:

```bash
hdfs dfs -ls /user/$USER/tp07
```

Create the WordCount input file:

```text
Hadoop makes big data processing scalable
MapReduce processes data in parallel
Hadoop stores data in HDFS
MapReduce uses mapper and reducer tasks
Data locality reduces network transfer
```

Upload the file:

```bash
hdfs dfs -put -f data/wordcount.txt /user/$USER/tp07/input/
```

Verify the uploaded file:

```bash
hdfs dfs -ls /user/$USER/tp07/input
hdfs dfs -cat /user/$USER/tp07/input/wordcount.txt
```
(task_1.png)

## Task 2 — WordCount Using Hadoop Streaming

### 1 Mapper

File: `src/wc_mapper.py`

```python
#!/usr/bin/env python3
import sys
import re

for line in sys.stdin:
    for word in re.findall(r"[A-Za-z0-9']+", line.lower()):
        print(f"{word}\t1")
```

### 2 Reducer

File: `src/wc_reducer.py`

```python
#!/usr/bin/env python3
import sys

current_word = None
current_count = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue

    word, value = line.split("\t", 1)
    count = int(value)

    if current_word == word:
        current_count += count
    else:
        if current_word is not None:
            print(f"{current_word}\t{current_count}")
        current_word = word
        current_count = count

if current_word is not None:
    print(f"{current_word}\t{current_count}")
```

### 3 Make scripts executable and locate the Streaming JAR

```bash
chmod +x src/wc_mapper.py src/wc_reducer.py
```

```bash
find "$HADOOP_HOME" -name 'hadoop-streaming*.jar'
```

Set the exact JAR path:

```bash
export STREAMING_JAR=/home/mouna/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar
```
(streaming_jar.png)

### 4 Execute the WordCount job

```bash
hadoop jar "$STREAMING_JAR" -files src/wc_mapper.py,src/wc_reducer.py -mapper "python3 wc_mapper.py" -reducer "python3 wc_reducer.py" -input /user/$USER/tp07/input/wordcount.txt -output /user/$USER/tp07/wordcount-output
```

Display the result:

```bash
hdfs dfs -cat /user/$USER/tp07/wordcount-output/part-*
```
(task2_success.png)
##  Task 3 — Campus Event Analytics

### 1 Upload the campus dataset

The input file is `data/campus_events.csv`. It contains a header and 12 event records.

Upload it to HDFS:

```bash
hdfs dfs -put -f data/campus_events.csv /user/$USER/tp07/input/
```

Verify:

```bash
hdfs dfs -ls /user/$USER/tp07/input
hdfs dfs -cat /user/$USER/tp07/input/campus_events.csv
```
(task3.png)

### 2 Objective A — Count check-ins by department

Mapper: `src/campus_mapper.py`

```python
#!/usr/bin/env python3
import sys
import csv

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0] == "event_id":
        continue
    if len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row

    if event_type.strip() == "check-in":
        print(f"{department.strip()}\t1")
```

Reducer: `src/campus_reducer.py`

```python
#!/usr/bin/env python3
import sys

current_key = None
total = 0

for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue

    key, value = line.split("\t", 1)
    value = int(value)

    if key == current_key:
        total += value
    else:
        if current_key is not None:
            print(f"{current_key}\t{total}")
        current_key = key
        total = value

if current_key is not None:
    print(f"{current_key}\t{total}")
```

Make scripts executable:

```bash
chmod +x src/campus_mapper.py src/campus_reducer.py
```

Run the job:

```bash
hadoop jar "$STREAMING_JAR" -files src/campus_mapper.py,src/campus_reducer.py -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/department-counts
```

Display the results:

```bash
hdfs dfs -cat /user/$USER/tp07/department-counts/part-*
```

Observed result:

```text
Computer Science    3
Mathematics         3
Physics             3
```
(result_A_3.png)

### 3 Objective B — Count events by event type

For this objective, the Mapper emits the event type as the key.

The relevant Mapper condition is:

```python
if event_type.strip():
    print(f"{event_type.strip()}\t1")
```

The same reducer is reused.

Execute:

```bash
hadoop jar "$STREAMING_JAR" -files src/campus_mapper.py,src/campus_reducer.py -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/event-type-counts
```

Display the results:

```bash
hdfs dfs -cat /user/$USER/tp07/event-type-counts/part-*
```

Observed result:

```text
check-in        9
library-entry   1
open-course     2
```

Before running Objective A or its reducer experiments again, restore the Objective A version of `campus_mapper.py`.
(result_B_3.png)

### 4 Objective C — Identify late check-ins

The objective is to identify check-ins occurring strictly after 08:15 UTC.

Mapper: `src/late_mapper.py`

```python
#!/usr/bin/env python3
import sys
import csv
from datetime import datetime, time

reader = csv.reader(sys.stdin)

for row in reader:
    if not row or row[0] == "event_id" or len(row) != 5:
        continue

    event_id, student_id, event_type, department, event_time = row

    if event_type.strip() != "check-in":
        continue

    ts = datetime.fromisoformat(event_time.replace("Z", "+00:00"))

    if ts.time().replace(tzinfo=None) > time(8, 15):
        print(f"{student_id}\t{department}\t{event_time}")
```

Identity reducer: `src/identity_reducer.py`

```python
#!/usr/bin/env python3
import sys

for line in sys.stdin:
    sys.stdout.write(line)
```

Make the scripts executable:

```bash
chmod +x src/late_mapper.py src/identity_reducer.py
```

Run the job:

```bash
hadoop jar "$STREAMING_JAR" -files src/late_mapper.py,src/identity_reducer.py -mapper "python3 late_mapper.py" -reducer "python3 identity_reducer.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/late-checkins
```

Display the output:

```bash
hdfs dfs -cat /user/$USER/tp07/late-checkins/part-*
```

Expected late check-ins:

```text
S204 Mathematics 2026-11-10T08:20:00Z
S411 Computer Science 2026-11-10T08:22:00Z
S204 Mathematics 2026-11-10T08:30:00Z
S204 Mathematics 2026-11-10T08:40:00Z
```
(result_C_3.png)
## Task 4 — Shuffle, Sort, Combiner, and Reducers

### 1 Experiment A — One reducer versus two reducers

The one-reducer output directory is:

```text
/user/$USER/tp07/department-counts
```

Run the job with two reducers:

```bash
hadoop jar "$STREAMING_JAR" -D mapreduce.job.reduces=2 -files src/campus_mapper.py,src/campus_reducer.py -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/department-counts-r2
```

Compare both results:

```bash

hdfs dfs -ls /user/$USER/tp07/department-counts
hdfs dfs -cat /user/$USER/tp07/department-counts/part-*

hdfs dfs -ls /user/$USER/tp07/department-counts-r2
hdfs dfs -cat /user/$USER/tp07/department-counts-r2/part-*
```
(result_A_4.png)

If an output directory already exists, remove only that experiment's output before rerunning:

```bash
hdfs dfs -rm -r /user/$USER/tp07/department-counts-r2
```

### 2 Experiment B — Add a Combiner

The reducer is reused as a combiner because integer summation is associative and commutative.

```bash
hadoop jar "$STREAMING_JAR" -files src/campus_mapper.py,src/campus_reducer.py -mapper "python3 campus_mapper.py" -combiner "python3 campus_reducer.py" -reducer "python3 campus_reducer.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/department-counts-combiner
```

Display the output:

```bash
hdfs dfs -cat /user/$USER/tp07/department-counts-combiner/part-*
```
(result_B_4.png)
### 7.3 Experiment C — Map-only job

The late-check-in Mapper is executed without a Reducer.

```bash
hadoop jar "$STREAMING_JAR" -D mapreduce.job.reduces=0 -files src/late_mapper.py -mapper "python3 late_mapper.py" -input /user/$USER/tp07/input/campus_events.csv -output /user/$USER/tp07/late-checkins-maponly
```

Display the output:

```bash
hdfs dfs -cat /user/$USER/tp07/late-checkins-maponly/part-*
```
(result_C_4.png)

### 4 Experiment D — Scale the input

Generate 10,000 synthetic event records using `generate_data.py`.

The generator creates:
- 10,000 data records.
- Three departments.
- Three event types.
- A CSV header.

Generate the dataset:

```bash
python3 generate_data.py
```

Check the number of lines:

```bash
wc -l data/campus_events_large.csv
```

Expected line count: 10,001, including the header.

Check the local file size:

```bash
du -h data/campus_events_large.csv
```

Create a new HDFS input directory:

```bash
hdfs dfs -mkdir -p /user/$USER/tp07/large-input
```

Upload the large dataset:

```bash
hdfs dfs -put -f data/campus_events_large.csv /user/$USER/tp07/large-input/
```

Verify the upload:

```bash
hdfs dfs -ls -h /user/$USER/tp07/large-input
```

Run the department aggregation job and measure elapsed time:

```bash
time hadoop jar "$STREAMING_JAR" -files src/campus_mapper.py,src/campus_reducer.py -mapper "python3 campus_mapper.py" -reducer "python3 campus_reducer.py" -input /user/$USER/tp07/large-input/campus_events_large.csv -output /user/$USER/tp07/large-department-counts
```

Display the results:

```bash
hdfs dfs -cat /user/$USER/tp07/large-department-counts/part-*
```
(result_D_4.png)

The final counts must be copied from the actual HDFS output into the report.

##  Task 5 — Job Monitoring and Troubleshooting

List active applications:

```bash
yarn application -list
```

The command may show zero active applications when all jobs have already finished.

Inspect a specific application using its actual Application ID:

```bash
yarn application -status application_1796116610658_0013
```

List the HDFS project directories:

```bash
hdfs dfs -ls /user/$USER/tp07
```

Display the department counts:

```bash
hdfs dfs -cat /user/$USER/tp07/department-counts/part-*
```

Open the YARN ResourceManager interface:

http://localhost:8088

The Applications page showed 12 completed applications
(result_1_task_5.png)
(result_2_task_5.png)