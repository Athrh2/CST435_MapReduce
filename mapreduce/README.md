# Member 2 – MapReduce Implementation

## 1. Overview

This module implements the MapReduce approach using Python and Hadoop Streaming to analyse the student performance dataset (`student_cleaned.csv`).

The implementation consists of:
- `mapper.py` – Reads student records and generates key-value pairs.
- `reducer.py` – Aggregates the key-value pairs and produces the final results.

## 2. Data Analysis

Four calculations are implemented:

| No. | Analysis | Description |
|---|---|---|
| 1 | Student Count by School | Counts the number of students in each school (GP and MS). |
| 2 | Average Grade by Gender | Calculates the average final grade (G3) for each gender. |
| 3 | Average Grade by Study Time | Calculates the average final grade (G3) for each study-time category. |
| 4 | Highest Grade by School | Finds the maximum final grade (G3) for each school. |

## 3. Execution Environment

- Docker Desktop
- Apache Hadoop 3.3.6
- Hadoop Streaming
- Python 3.6.8

## 4. Execution Instructions

The Hadoop Streaming JAR is located at:

`/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar`

The input dataset and Python scripts are placed inside the container's `/data` directory.

Run the following command inside the Hadoop container:

```bash
rm -rf /data/output

hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
  -input /data/input/student_cleaned.csv \
  -output /data/output \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -file /data/mapper.py \
  -file /data/reducer.py
```

To display the results:

```bash
cat /data/output/part-00000
```

## 5. Output Verification

The Hadoop Streaming output was compared against the sequential output provided by Member 1.

All 10 output records matched the expected results.

| Analysis | Result |
|---|---|
| Average grade by gender | F: 9.966346, M: 10.914439 |
| Average grade by study time | 1: 10.047619, 2: 10.171717, 3: 11.400000, 4: 11.259259 |
| Student count by school | GP: 349, MS: 46 |
| Highest grade by school | GP: 20, MS: 19 |

## 6. Output Files

- `results/hadoop_output.tsv` – Final Hadoop Streaming output.
- `results/sequential_output.tsv` – Sequential output used for comparison.

**Note:** The recorded execution used Hadoop's LocalJobRunner inside a Docker container. It was a single-container execution, not a multi-node Hadoop cluster.