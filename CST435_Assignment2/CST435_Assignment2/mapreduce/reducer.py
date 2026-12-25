import sys


def emit_result(key, total, count, maximum):
    analysis, category = key.split("|", 1)

    if analysis == "COUNT_SCHOOL":
        print(f"{key}\t{total}")

    elif analysis in ("AVG_GENDER", "AVG_STUDYTIME"):
        average = total / count
        print(f"{key}\t{average:.6f}")

    elif analysis == "MAX_SCHOOL":
        print(f"{key}\t{maximum}")


def reducer():
    current_key = None
    total = 0
    count = 0
    maximum = None

    for line in sys.stdin:
        line = line.strip()

        if not line:
            continue

        key, value_text = line.split("\t", 1)
        value = int(value_text)

        if key != current_key:

            if current_key is not None:
                emit_result(current_key, total, count, maximum)

            current_key = key
            total = value
            count = 1
            maximum = value

        else:
            total += value
            count += 1

            if value > maximum:
                maximum = value

    if current_key is not None:
        emit_result(current_key, total, count, maximum)


if __name__ == "__main__":
    reducer()