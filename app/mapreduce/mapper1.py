import json
import re
import sys
from collections import Counter


def tokenize(text):
    return [token for token in re.findall(r"\w+", text.lower(), flags=re.UNICODE) if any(char.isalnum() for char in token)]


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue
    parts = line.split("\t", 2)
    if len(parts) != 3:
        continue

    doc_id, title, text = parts
    tokens = tokenize(text)
    if not doc_id or not title or not tokens:
        continue

    payload = {
        "title": title,
        "doc_length": len(tokens),
        "terms": Counter(tokens),
    }
    print(f"{doc_id}\t{json.dumps(payload, sort_keys=True)}")
