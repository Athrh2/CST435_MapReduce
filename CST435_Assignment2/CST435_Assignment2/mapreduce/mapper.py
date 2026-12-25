# Mapper: Read student records and emit key-value pairs
# Works on any input split, including splits without the CSV header

import sys
import csv


def mapper():

    # Column order in student_cleaned.csv: school, sex, studytime, G3
    for row in csv.reader(sys.stdin):

        # Skip blank lines and the header line
        if not row or row[0] == "school":
            continue

        school = row[0].strip()
        gender = row[1].strip()
        studytime = int(row[2])
        grade = int(row[3])

        # Analysis 1: Student count by school
        print(f"COUNT_SCHOOL|{school}\t1")

        # Analysis 2: Average grade by gender
        print(f"AVG_GENDER|{gender}\t{grade}")

        # Analysis 3: Average grade by study time
        print(f"AVG_STUDYTIME|{studytime}\t{grade}")

        # Analysis 4: Highest grade by school
        print(f"MAX_SCHOOL|{school}\t{grade}")


if __name__ == "__main__":
    mapper()
