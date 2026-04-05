# big-data-assignment2

# How to run
## Step 1: Install prerequisites
- Docker
- Docker compose
## Step 2: Run the command
```bash
docker compose up 
```
This will create 3 containers, a master node and a worker node for Hadoop, and a Cassandra server. The master node will run the script `app/app.sh` as an entrypoint. The data preparation step stores source documents in `/data` in HDFS, prepares `/input/data`, creates `/indexer/index`, `/indexer/vocabulary`, and `/indexer/statistics`, then loads these artifacts into Cassandra and runs sample BM25 queries.
