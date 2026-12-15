# Real-Time Binance Data Pipeline (Batch + Streaming)

**Developed as part of the NTI Hire Ready program.**

## 1. Overview

An end-to-end pipeline that ingests live Binance trades and processes them two ways:

- **Streaming:** 10-second statistics per symbol, updated live on a Grafana dashboard.
- **Batch:** every raw trade archived to HDFS, and a Spark job that reads all stored data and produces a summary report.

The layout follows the architecture diagram from the course. One difference: Grafana runs on Windows, not in the VM (see Section 10).

## 2. Architecture

```
Binance WebSocket (live trades)
        │
        ▼
~/access.log  ◄── Python producer (binance_stream.py)
        │
        ▼
Flume agent a1  (exec source: tail -F → memory channel → Kafka sink)
        │
        ▼
Kafka topic: binance-trades
        │
        ├── Flume agent a2 (Kafka source → HDFS sink, new file every 60 s)
        │        │
        │        ▼
        │   HDFS /user/bigdata/binance_trades            ← BATCH: raw archive
        │        │
        │        ▼
        │   Spark batch job (batch_report.py)
        │        │
        │        ▼
        │   HDFS /user/bigdata/batch_report              ← BATCH: summary report
        │
        └── Spark Structured Streaming (10 s windows, update mode)
                 │
                 ▼
            InfluxDB 1.8 (db: binance, measurement: trades_10s)
                 │
                 ▼
            Grafana dashboard (Windows)                  ← STREAMING: live view
```

## 3. Components

| Component | Version | Role |
|---|---|---|
| Binance public WebSocket | — | Live trades, no API key |
| Python 3.7.4 (Anaconda) + websocket-client | 1.6.1 | Producer: one trade per line in `access.log` |
| Apache Flume | 1.7.0 | Agent a1: log → Kafka. Agent a2: Kafka → HDFS |
| Apache Kafka | 2.5.0 (bundled Zookeeper 3.5.7) | Broker, topic `binance-trades` |
| Hadoop HDFS | 2.7.3 | Raw archive and batch report storage |
| Apache Spark | 3.0.1 | Streaming job (Kafka → InfluxDB) and batch job (HDFS → CSV) |
| InfluxDB | 1.8.10 | Stores the 10-second windows |
| Grafana | 13.4.0 | Dashboard on top of InfluxDB |
| Java | 1.8.0_252 | Runtime for Kafka, Flume, Hadoop, Spark |

## 4. Ports

| Port | Service | Where |
|---|---|---|
| 2181 | Zookeeper | VM |
| 9092 | Kafka | VM |
| 9000 | HDFS (fs.defaultFS) | VM |
| 50070 | HDFS NameNode web UI | VM |
| 8086 | InfluxDB | VM (opened to the host through iptables) |
| 3000 | Grafana | Windows host |

## 5. Project Files

**VM (`/home/bigdata`):**
- `binance_stream.py`: producer
- `access.log`: raw trade lines (input to Flume a1)
- `spark_stream.py`: Spark streaming job
- `batch_report.py`: Spark batch job
- `apache-flume-1.7.0-bin/conf/binance-agent.conf`: Flume a1
- `apache-flume-1.7.0-bin/conf/binance-hdfs.conf`: Flume a2
- Logs: `producer.log`, `flume1.log`, `flume2.log`, `apache-flume-1.7.0-bin/logs/flume.log`, `spark.log`, `batch.log`, `kafka.log`, `zk.log`, `influxd.log`

**Windows:** `C:\grafana\grafana-13.4.0\bin\grafana.exe`. A test copy of the producer ran from `Downloads` before it moved to the VM.

## 6. Data Source

Binance public trade stream, no authentication:

```
wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
```

Fields used from each message: `s` (symbol), `p` (price, string), `q` (quantity in the base asset, string), `T` (trade time in ms).

The producer writes each message as one line in `~/access.log`. It runs in a `while True` loop, so it reconnects after a drop. Binance also closes WebSocket connections after 24 hours.

## 7. Streaming Layer

1. **Flume a1** tails `access.log` (`tail -F`) into a memory channel and pushes each line to Kafka topic `binance-trades`.
2. **Spark Structured Streaming** reads the topic from `latest`, parses JSON with an explicit schema, and groups trades into **10-second windows** per symbol: trade count, average price, and total volume.
3. A **1-minute watermark** tells Spark when it can drop old window state.
4. A micro-batch runs every **10 seconds**. A `foreachBatch` function writes each window to InfluxDB as a point in `trades_10s`, tagged by `symbol`.
5. Writing a window again overwrites its point, so a window that is still changing stays correct.

**Design note:** I first replaced Spark with a plain Python consumer to save RAM. The course diagram requires Spark, so I restored it and kept the same logic inside the Spark job.

## 8. Batch Layer

1. **Flume a2** reads the same Kafka topic with its own consumer group (`flume-hdfs-batch-2`, `auto.offset.reset = earliest`) and writes raw messages to HDFS. A new file is created every **60 seconds**. Each file is written as `.tmp` and renamed when complete.
2. **`batch_report.py`** is a Spark batch job, run on demand. It reads every completed file with the glob `trades.[0-9]*[0-9]`, which skips the file still being written. It groups by symbol and writes a CSV with `_SUCCESS` to `/user/bigdata/batch_report`. It does not use Kafka, which is what makes it batch.

**Report (data from Dec 14, 2026 17:15 to Dec 15, 2026 18:26):**

| Symbol | Trades | Avg price | Min | Max | Total qty |
|---|---|---|---|---|---|
| BTCUSDT | 2,579,175 | 45,906.54 | 43,679.48 | 47,273.22 | 15,724.3744 |
| ETHUSDT | 873,796 | 1,408.39 | 1,356.81 | 1,472.26 | 155,798.7661 |

The window has gaps from service restarts, and those gaps are part of the data.

## 9. Grafana Dashboard

**Data source:** InfluxDB, InfluxQL, URL `http://<VM IP>:8086`, database `binance`, HTTP method GET. Refresh every 10 s, time range Last 1 hour.

| Panel | Query (InfluxQL) |
|---|---|
| BTC/USDT Avg Price (10s) | `SELECT mean("avg_price") FROM "trades_10s" WHERE "symbol" = 'BTCUSDT' AND $timeFilter GROUP BY time($__interval) fill(null)` |
| ETH/USDT Avg Price (10s) | Same, with `'ETHUSDT'` |
| Trades per 10s (by symbol) | `SELECT sum("trades") FROM "trades_10s" WHERE $timeFilter GROUP BY time($__interval), "symbol" fill(0)` |
| Traded Volume per 10s | `SELECT sum("volume") FROM "trades_10s" WHERE $timeFilter GROUP BY time($__interval), "symbol" fill(0)` |
| Average Trade Size | `SELECT sum("volume")/sum("trades") FROM "trades_10s" WHERE $timeFilter GROUP BY time($__interval), "symbol" fill(null)` |
| Latest BTC/USDT Price (Stat) | `SELECT last("avg_price") FROM "trades_10s" WHERE "symbol" = 'BTCUSDT'` |

Volume is in each coin's own unit (BTC for BTCUSDT, ETH for ETHUSDT), so the volume chart compares different units.

## 10. Environment

- **Host:** Windows laptop, 8 GB RAM, VMware Workstation. VMnet8 is the NAT network (`192.168.25.0/24`, host `.1`).
- **VM:** course VM running CentOS 6.5 (glibc 2.12). Hadoop, Flume, Kafka, Spark, Hive, HBase, Flink, and Anaconda were already installed. RAM set to 5 GB (Linux reports 4.8 GB). Python 3.7.4 from Anaconda.
- **Why Grafana runs on Windows:** I did not try to run Grafana inside the VM. CentOS 6.5 ships glibc 2.12, so I expected a current Grafana build to need a newer version. That was an assumption and I did not test it.
- **VM IP:** it changes after restarts (`.147`, then `.148`, then `.149`), so the Grafana URL must be checked after each restart.

## 11. Linux Terminal Work (VM)

- **Checking the environment:** `cat /etc/redhat-release`, `java -version`, `python3 --version`, `which hadoop flume-ng`, `ls ~`, `free -m`, `hostname -I`, `date -u`.
- **Background services:** each long-running service starts with `nohup … &` and writes to a log. `jps`, `pgrep`, and `tail` confirm they run.
- **Zookeeper and Kafka:** `unset CLASSPATH` first, because `.bashrc` adds Hadoop and Hive jars with an older Zookeeper. `KAFKA_HEAP_OPTS` limits heap size. `kafka-topics.sh --create` and `--list` manage the topic.
- **HDFS:** `start-dfs.sh`, `hdfs dfsadmin -report` (checks live DataNodes), `hdfs dfs -mkdir`, `-ls`, `-du -s -h`, `-cat`.
- **Flume:** `flume-ng agent -c conf -f conf/<file>.conf -n <agent>`. Stop a bad agent with `kill <pid>`.
- **Spark:** `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.1 --driver-memory 768m` for streaming. `spark-submit --driver-memory 1g batch_report.py` for batch. `spark.log` and `batch.log` record progress.
- **InfluxDB:** started with `influxd` in the background. Checked with `curl localhost:8086/ping` (expects 204), `SHOW DATABASES`, `CREATE DATABASE binance`, and `SELECT`.
- **Python:** `python3 -m pip install websocket-client` and `python3 -m pip install influxdb`.
- **Debugging:** `grep -n -E "ERROR|Exception" <log>`, `netstat -ltn | grep 8086`, `rm -rf /tmp/binance_checkpoint` to reset Spark offsets.
- **Firewall:** `sudo iptables -I INPUT 5 -p tcp --dport 8086 -m state --state NEW -j ACCEPT`, then `sudo service iptables save`.
- **Downloads:** `curl -L --tlsv1.2 -O <url>` (`wget` failed with an SSL error on this OS).
- **Flume a2 config:** `transactionCapacity = 1000`, new consumer group, `rollInterval = 60`.

## 12. Windows PowerShell Work

- `python -m pip install websocket-client`, then `python binance_stream.py` to test the Binance connection from the host first.
- `Get-ChildItem ~\Downloads\grafana*` to confirm the download.
- `tar -xzf grafana_13.4.0_…_windows_amd64.tar.gz -C C:\grafana` to extract. `tar.exe` does not expand `~`, so the file name was used directly.
- `Test-NetConnection -ComputerName <VM IP> -Port 8086` to check the path to InfluxDB.
- `ipconfig | Select-String "VMnet8"` and `Get-NetAdapter` to check the VMware network.
- `Get-Service | Where-Object { $_.Name -like "VM*" }` to check VMware services.
- `cd C:\grafana\grafana-13.4.0\bin` then `.\grafana.exe server`, then open `http://localhost:3000`.

## 13. Problems and Fixes

| Problem | Cause | Fix |
|---|---|---|
| Kafka: `NoSuchMethodError` on ZooKeeper | `.bashrc` puts Hadoop's Zookeeper 3.4 on the classpath | `unset CLASSPATH` before starting Kafka |
| Kafka: `InconsistentClusterIdException` | Old broker metadata in `/tmp/kafka-logs` | Removed the stale directory |
| Kafka: `NodeExists` on `/brokers/ids/0` | Old broker session still registered in Zookeeper | Restarted Kafka after a short wait |
| Flume a2: "Put queue … capacity 100 full" | Kafka source batch (1000) larger than channel transaction (100) | `transactionCapacity = 1000` and a new consumer group |
| Flume: heap stays at 20 MB | `JAVA_OPTS` is overridden by the `flume-ng` script | Not fixed; runs fine at this load |
| Spark: `Cannot fetch record for offset … in 120000 ms` | Checkpoint pointed to offsets Kafka could not serve in time | Removed `/tmp/binance_checkpoint` and restarted |
| Spark: `SSLHandshakeException` for bintray | Ivy tried an old repository | Non-fatal; the package loaded from Maven |
| Spark: "Current batch is falling behind" | First batch after restart catches up on backlog | Expected; it settles |
| `wget` SSL handshake failure | CentOS 6.5 OpenSSL too old for the server | `curl --tlsv1.2` |
| Port 8086 refused from Windows | iptables `REJECT` rule with no exception for 8086 | `ACCEPT` rule before the reject, then saved |
| Grafana: `i/o timeout` to InfluxDB | VM IP changed after restarts, and Windows sometimes routed through Wi-Fi | Checked `hostname -I` and VMnet8, updated the data source URL |
| Grafana: `ERR_CONNECTION_REFUSED` | Grafana process stopped after a reboot | Started `grafana.exe server` again |
| Grafana: panel stays "Run a query" | Query from the panel editor did not run | Ran the query in Explore, then Add → Add to dashboard |
| Windows: `grafana-server.exe` not found | Grafana 13.4 binary is `grafana.exe` | Used `.\grafana.exe server` |
| Windows: `tar` cannot read `~\Downloads\…` | `tar.exe` does not expand `~` | Used the file name only from inside Downloads |
| HDFS UI: "File not found" | Path typed in the Firefox address bar was read as `file://` | Used `http://localhost:50070/explorer.html#/user/bigdata/…` |

## 14. Limitations

- Single VM, single Kafka broker, single DataNode, Spark in local mode. No replication.
- Data gaps from restarts and failures. They are visible on the dashboard and are not filled.
- Grafana runs on Windows, not in the VM (see Section 10).
- Flume runs with the default 20 MB heap.
- No authentication on InfluxDB or HDFS. This is only acceptable for a local project.
- The batch job runs on demand. It is not scheduled.
- Volume charts mix units (BTC and ETH).
- Kafka 2.5 with Zookeeper, not KRaft, because that is the version on the course VM.
- The VM IP changes after restarts, so Grafana must be updated.

## 15. How to Run

Start in this order.

**VM terminal:**

```bash
# 1. InfluxDB
cd ~/Desktop
nohup ./influxdb-1.8.10-1/usr/bin/influxd > influxd.log 2>&1 &

# 2. Zookeeper, then Kafka
cd ~/kafka_2.12-2.5.0
unset CLASSPATH
KAFKA_HEAP_OPTS="-Xmx256M -Xms256M" nohup bin/zookeeper-server-start.sh config/zookeeper.properties > zk.log 2>&1 &
sleep 10
KAFKA_HEAP_OPTS="-Xmx512M -Xms512M" nohup bin/kafka-server-start.sh config/server.properties > kafka.log 2>&1 &
sleep 15

# 3. HDFS
~/hadoop-2.7.3/sbin/start-dfs.sh

# 4. Producer
cd ~
nohup python3 ~/binance_stream.py > producer.log 2>&1 &

# 5. Flume agents
cd ~/apache-flume-1.7.0-bin
nohup bin/flume-ng agent -c conf -f conf/binance-agent.conf -n a1 > flume1.log 2>&1 &
nohup bin/flume-ng agent -c conf -f conf/binance-hdfs.conf -n a2 > flume2.log 2>&1 &
sleep 20

# 6. Spark streaming job
# Only remove the checkpoint if the previous run failed:
# rm -rf /tmp/binance_checkpoint
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3
nohup ~/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.1 --driver-memory 768m ~/spark_stream.py > spark.log 2>&1 &
```

**Batch report (run whenever needed):**

```bash
nohup ~/spark/bin/spark-submit --driver-memory 1g ~/batch_report.py > batch.log 2>&1 &
```

**Windows:** open PowerShell, then `cd C:\grafana\grafana-13.4.0\bin` and `.\grafana.exe server`. Open `http://localhost:3000`.

**Checks:** `jps`, `curl -i localhost:8086/ping` (expects 204), `tail -n 1 ~/access.log`, and `hdfs dfs -ls /user/bigdata/binance_trades`.

## 16. Results

- **Live dashboard:** BTC and ETH average prices every 10 seconds, trade counts, traded volume, average trade size, and latest BTC price.
- **Raw archive:** `/user/bigdata/binance_trades`, a new file every minute, about 529 MB at the time of the batch run.
- **Batch report:** `/user/bigdata/batch_report` with `_SUCCESS` and a CSV summary (Section 8).
