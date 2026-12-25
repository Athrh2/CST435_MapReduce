# CST435 Assignment 2: Student performance analysis with Hadoop MapReduce

Run with Docker Compose, Apache Hadoop 3.5.0 (YARN) and Python 3.12.3.

## Folders
- dataset/: original and cleaned data (395 records)
- sequential/: preprocessing and sequential program
- mapreduce/: mapper.py and reducer.py (official version)
- docker/: docker-compose.yaml and Hadoop config
- results/: outputs and verification from the earlier single-container test

## Run (PowerShell, from this folder)
    cd docker
    docker compose down
    docker compose up -d --scale datanode=2 --scale nodemanager=2

For the single-worker baseline, use `docker compose up -d` instead. Wait about 1 minute.

    docker compose exec namenode mkdir -p /tmp/proj
    docker compose cp ../mapreduce/mapper.py namenode:/tmp/proj/
    docker compose cp ../mapreduce/reducer.py namenode:/tmp/proj/
    docker compose cp ../dataset/student_cleaned.csv namenode:/tmp/proj/
    docker compose exec namenode bash

## Inside the container
    cd /tmp/proj
    hdfs dfsadmin -safemode wait
    hdfs dfs -mkdir -p /cst435/input
    hdfs dfs -put -f student_cleaned.csv /cst435/input/
    hdfs dfs -rm -r -f /cst435/output
    time hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar -D mapreduce.job.maps=4 -files mapper.py,reducer.py -input /cst435/input -output /cst435/output -mapper "python3 mapper.py" -reducer "python3 reducer.py"
    hdfs dfs -cat /cst435/output/part-00000

## Cluster results (one run each, 23 December 2026)
| Workers | Input splits | Time |
|---|---|---|
| 1 | 4 | 47.632 s |
| 2 | 4 | 31.929 s |

Both matched the sequential output. All containers ran on one laptop.
