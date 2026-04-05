import sys


def flush(term, count):
    if term is None:
        return
    print(f"{term}\t{count}")


def main():
    current_term = None
    current_count = 0

    for raw_line in sys.stdin:
        line = raw_line.rstrip("\n")
        if not line:
            continue
        term, count = line.split("\t", 1)
        if current_term is not None and term != current_term:
            flush(current_term, current_count)
            current_count = 0
        current_term = term
        current_count += int(count)

    flush(current_term, current_count)


if __name__ == "__main__":
    main()
