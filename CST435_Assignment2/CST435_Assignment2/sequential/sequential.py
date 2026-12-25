
import csv
import time
from pathlib import Path
from collections import defaultdict

# File locations
BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = BASE_DIR / "dataset" / "student_cleaned.csv"
OUTPUT_FILE = BASE_DIR / "results" / "sequential_output.tsv"
TIMING_FILE = BASE_DIR / "results" / "sequential_timing.txt"

OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)


def analyze_students():

    # Start measuring processing time
    start_time = time.perf_counter()

    school_count = defaultdict(int)

    gender_sum = defaultdict(int)
    gender_count = defaultdict(int)

    study_sum = defaultdict(int)
    study_count = defaultdict(int)

    school_max = defaultdict(int)

    total_students = 0

    # Read dataset sequentially
    with INPUT_FILE.open("r", newline="", encoding="utf-8") as file:

        reader = csv.DictReader(file)

        for row in reader:

            school = row["school"]
            gender = row["sex"]
            studytime = int(row["studytime"])
            grade = int(row["G3"])

            total_students += 1

            # Analysis 1: Student count by school
            school_count[school] += 1

            # Analysis 2: Average grade by gender
            gender_sum[gender] += grade
            gender_count[gender] += 1

            # Analysis 3: Average grade by study time
            study_sum[studytime] += grade
            study_count[studytime] += 1

            # Analysis 4: Highest grade by school
            school_max[school] = max(
                school_max[school],
                grade
            )

    # Prepare final results
    results = {}

    for school, count in school_count.items():
        results[f"COUNT_SCHOOL|{school}"] = str(count)

    for gender in gender_sum:
        average = gender_sum[gender] / gender_count[gender]
        results[f"AVG_GENDER|{gender}"] = f"{average:.6f}"

    for studytime in study_sum:
        average = study_sum[studytime] / study_count[studytime]
        results[f"AVG_STUDYTIME|{studytime}"] = f"{average:.6f}"

    for school, grade in school_max.items():
        results[f"MAX_SCHOOL|{school}"] = str(grade)

    # Save sorted results
    with OUTPUT_FILE.open("w", encoding="utf-8") as file:
        for key, value in sorted(results.items()):
            file.write(f"{key}\t{value}\n")

    # Stop measuring processing time
    end_time = time.perf_counter()
    execution_time = end_time - start_time

    # Display results
    print("=" * 50)
    print("STUDENT PERFORMANCE ANALYSIS")
    print("Sequential Processing")
    print("=" * 50)

    print("\n1. Number of students by school")
    for school, count in sorted(school_count.items()):
        print(f"{school}: {count}")

    print("\n2. Average final grade by gender")
    for gender in sorted(gender_sum):
        average = gender_sum[gender] / gender_count[gender]
        print(f"{gender}: {average:.4f}")

    print("\n3. Average final grade by study time")
    for studytime in sorted(study_sum):
        average = study_sum[studytime] / study_count[studytime]
        print(f"Study time {studytime}: {average:.4f}")

    print("\n4. Highest final grade by school")
    for school, grade in sorted(school_max.items()):
        print(f"{school}: {grade}")

    print("\n" + "=" * 50)
    print("Total students:", total_students)
    print(f"Execution time: {execution_time:.6f} seconds")
    print("Results saved to:", OUTPUT_FILE)
    print("=" * 50)

    # Save timing information
    #with TIMING_FILE.open("w", encoding="utf-8") as file:
    #    file.write(f"Records: {total_students}\n")
    #   file.write(f"Execution time: {execution_time:.9f} seconds\n")
    with TIMING_FILE.open("a", encoding="utf-8") as file:
        file.write(f"Records: {total_students}\n")
        file.write(f"Execution time: {execution_time:.9f} seconds\n")
        file.write("-" * 35 + "\n")

if __name__ == "__main__":
    analyze_students()
