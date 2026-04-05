import sys


for raw_line in sys.stdin:
    line = raw_line.rstrip("\n")
    if not line:
        continue
    parts = line.split("\t", 1)
    if len(parts) != 2 or not parts[0]:
        continue
    print(f"{parts[0]}\t1")
