
# Mapper: Read student records and emit key-value pairs

import sys
import csv


def mapper():

    # Read CSV records from standard input
    reader = csv.DictReader(sys.stdin)

    for row in reader:

        # Extract student information
        school = row["school"].strip()
        gender = row["sex"].strip()
        studytime = int(row["studytime"])
        grade = int(row["G3"])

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
