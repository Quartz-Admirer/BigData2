import sys


def main():
    totals = {"TOTAL_DOCS": 0, "TOTAL_DOC_LENGTH": 0}

    for raw_line in sys.stdin:
        line = raw_line.rstrip("\n")
        if not line:
            continue
        name, value = line.split("\t", 1)
        if name not in totals:
            continue
        totals[name] += int(value)

    total_docs = totals["TOTAL_DOCS"]
    total_doc_length = totals["TOTAL_DOC_LENGTH"]
    average_doc_length = (total_doc_length / total_docs) if total_docs else 0.0

    print(f"TOTAL_DOCS\t{total_docs}")
    print(f"TOTAL_DOC_LENGTH\t{total_doc_length}")
    print(f"AVG_DOC_LENGTH\t{average_doc_length}")


if __name__ == "__main__":
    main()
