## app folder
This folder contains the data folder and all scripts and source code that are required to run your simple search engine. 

### data
This folder stores the text documents required to index. Here you can find 1000 plain-text documents generated from the parquet source.

### mapreduce
This folder stores the mapper `mapperx.py` and reducer `reducerx.py` scripts for the Hadoop Streaming pipelines that build the HDFS index artifacts.

### app.py
This is a Python file to inspect the current Cassandra index and print table counts/statistics.

### app.sh
The entrypoint for the executables in your repository and includes all commands that will run your programs in this folder.

### create_index.sh
A script to run the Hadoop MapReduce indexing pipelines and store `/indexer/index`, `/indexer/vocabulary`, and `/indexer/statistics` in HDFS. By default it reads `/input/data`.

### index.sh
A script to create the HDFS index with `create_index.sh` and then load it to Cassandra with `store_index.sh`. By default it reads `/input/data` from HDFS, and it can also accept a different HDFS input folder path as its first argument.

### prepare_data.py
The script that will create documents from parquet file. You can run it in the driver.

### prepare_data.sh
The script that will run the previous Python file, store the raw documents in `/data` in HDFS, and prepare `/input/data` in HDFS as one-partition input for the first Hadoop Streaming pipeline.

### query.py
A PySpark application that reads the query from stdin, reads the index and vocabulary from Cassandra, calculates BM25 scores, and retrieves the top 10 relevant documents.

### requirements.txt
This file contains all Python depenedencies that are needed for running the programs in this repository. This file is read by pip when installing the dependencies in `app.sh` script.

### search.sh
This script will be responsible for running the `query.py` PySpark app on Hadoop YARN cluster.


### start-services.sh
This script will initiate the services required to run Hadoop components. This script is called in `app.sh` file.


### store_index.sh
This script reads `/indexer/index`, `/indexer/vocabulary`, and `/indexer/statistics` from HDFS and loads them into the Cassandra tables required by the ranker.
