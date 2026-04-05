import re
import sys


def tokenize(text):
    return [token for token in re.findall(r"\w+", text.lower(), flags=re.UNICODE) if any(char.isalnum() for char in token)]


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue
    parts = line.split("\t", 2)
    if len(parts) != 3:
        continue
    _, _, text = parts
    tokens = tokenize(text)
    if not tokens:
        continue
    print("TOTAL_DOCS\t1")
    print(f"TOTAL_DOC_LENGTH\t{len(tokens)}")
