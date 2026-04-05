import sys
import json


def main():
    for raw_line in sys.stdin:
        line = raw_line.rstrip("\n")
        if not line:
            continue

        doc_id, payload_json = line.split("\t", 1)
        payload = json.loads(payload_json)
        title = str(payload["title"]).strip()
        doc_length = int(payload["doc_length"])
        term_freqs = payload["terms"]

        for term, term_freq in sorted(term_freqs.items()):
            print(f"{term}\t{doc_id}\t{title}\t{doc_length}\t{int(term_freq)}")


if __name__ == "__main__":
    main()
