
import csv
from pathlib import Path

# Project folder
BASE_DIR = Path(__file__).resolve().parent.parent

# Input and output files
INPUT_FILE = BASE_DIR / "dataset" / "student-mat.csv"
OUTPUT_FILE = BASE_DIR / "dataset" / "student_cleaned.csv"

# Selected attributes
FIELDS = ["school", "sex", "studytime", "G3"]

total_records = 0
valid_records = 0
invalid_records = 0

with INPUT_FILE.open("r", encoding="utf-8-sig", newline="") as infile, \
     OUTPUT_FILE.open("w", encoding="utf-8", newline="") as outfile:

    reader = csv.DictReader(infile, delimiter=";")

    writer = csv.DictWriter(
        outfile,
        fieldnames=FIELDS
    )

    writer.writeheader()

    for row in reader:
        total_records += 1

        try:
            school = row["school"].strip()
            sex = row["sex"].strip()
            studytime = int(row["studytime"])
            grade = int(row["G3"])

            # Validate values
            if school not in ["GP", "MS"]:
                raise ValueError("Invalid school")

            if sex not in ["F", "M"]:
                raise ValueError("Invalid gender")

            if studytime not in [1, 2, 3, 4]:
                raise ValueError("Invalid study time")

            if not 0 <= grade <= 20:
                raise ValueError("Invalid grade")

            writer.writerow({
                "school": school,
                "sex": sex,
                "studytime": studytime,
                "G3": grade
            })

            valid_records += 1

        except (ValueError, TypeError, KeyError):
            invalid_records += 1

print("DATA PREPROCESSING COMPLETED")
print("-" * 35)
print("Original records:", total_records)
print("Valid records:", valid_records)
print("Invalid records:", invalid_records)
print("Selected columns:", len(FIELDS))
print("Output file:", OUTPUT_FILE)
