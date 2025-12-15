# Prometheus Big Data Observability Lab

A comprehensive, reproducible lab demonstrating **observability in Big Data ecosystems** using Prometheus, Grafana, Hadoop, and simulated streaming pipelines (Kafka + Spark).

## 🎯 Objective

This lab demonstrates how Prometheus is used to observe, diagnose, and explain performance problems in distributed data systems. Students will:

* Run a complete Hadoop + YARN cluster
* Simulate Kafka and Spark streaming metrics
* Observe realistic incidents: load spikes, bottlenecks, lag accumulation, recovery
* Understand how metrics, dashboards, and alerts work together in Big Data systems

**This lab is fully reproducible and designed for learning observability principles.**

---

## 🧠 What You Will Learn

### Big Data Systems Behavior
* How distributed storage (HDFS) and resource management (YARN) work
* How streaming pipelines process data (Kafka → Spark pattern)
* What happens when processing can't keep up with ingestion

### Observability Principles
* Metrics describe **system behavior** (CPU, memory, throughput, lag)
* Time-series reveal **cause → effect relationships**
* Dashboards provide **situational awareness**
* Alerts formalize **operational knowledge**

These principles apply to **Hadoop, Spark, Kafka, Flink, Kubernetes, and all distributed systems**.

---

## 🏗 Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│  HDFS Cluster (NameNode + 3 DataNodes)                      │
│  YARN Cluster (ResourceManager + 3 NodeManagers)            │
└─────────────────────────────────────────────────────────────┘
                            │
                            ├─── Hadoop Metrics Exporter (9100)
                            │
┌─────────────────────────────────────────────────────────────┐
│  Fake Streaming Pipeline (Kafka + Spark simulation)         │
└─────────────────────────────────────────────────────────────┘
                            │
                            ├─── Streaming Metrics Exporter (9200)
                            │
                            ▼
                     ┌──────────────┐
                     │  Prometheus  │  (Time-Series DB)
                     │    :9090     │
                     └──────────────┘
                            │
                            ▼
                     ┌──────────────┐
                     │   Grafana    │  (Visualization)
                     │    :3000     │
                     └──────────────┘
```

---

## 📦 Prerequisites

* **Docker** (with Docker Compose)
* **Python 3.11+** (for running exporters on host)
* **8GB RAM minimum** (recommended: 12GB+)
* **A web browser**

**No Hadoop, Kafka, or Spark knowledge required** - the lab explains concepts as you go.

---

## 📁 Project Structure

```
prometheus-big-data-lab/
├── docker-compose.yml           # Full stack orchestration
├── hadoop.env                   # Hadoop cluster configuration
├── exporter.py                  # Hadoop metrics exporter (HDFS/YARN)
├── prometheus/
│   ├── prometheus.yml          # Prometheus configuration
│   └── alerts.yml              # Alert rules
├── grafana/
│   ├── dashboards/
│   │   └── big-data-observability.json
│   └── provisioning/
│       └── dashboards.yml      # Auto-load dashboards
├── fake-streaming/
│   ├── Dockerfile
│   └── fake_streaming_exporter.py  # Kafka/Spark simulation
└── README.md                    # This file
```

---

## 🚀 Getting Started - Step by Step

### Step 1: Clone or Download This Repository

```bash
git clone https://github.com/Ahmed-BenAhmed/prometheus-big-data-lab.git

cd prometheus-big-data-lab
```

Or download and extract the ZIP file.

---

### Step 2: Verify Docker is Running

Before starting, ensure Docker Desktop (or Docker Engine) is running on your system.

**Windows/Mac:**
```powershell
docker info
```

**Linux:**
```bash
docker info
```

If you see Docker information, you're ready to proceed. If not, start Docker Desktop.

---

### Step 3: Start the Hadoop Cluster

Start the HDFS and YARN services:

**Windows (PowerShell):**
```powershell
docker compose up -d namenode datanode1 datanode2 datanode3 resourcemanager nodemanager1 nodemanager2 nodemanager3
```

**Linux/Mac (Bash):**
```bash
docker compose up -d namenode datanode1 datanode2 datanode3 resourcemanager nodemanager1 nodemanager2 nodemanager3
```

**What's happening:**
* 1 NameNode (HDFS master)
* 3 DataNodes (HDFS storage)
* 1 ResourceManager (YARN master)
* 3 NodeManagers (YARN workers)

**Wait 60-90 seconds** for Hadoop to initialize. The services need time to:
1. Start JVM processes
2. Establish RPC connections
3. Format HDFS (first run only)
4. Register DataNodes with NameNode
5. Register NodeManagers with ResourceManager

---

### Step 4: Verify Hadoop Cluster is Running

Check that all services are healthy:

```bash
docker compose ps
```

You should see all 7 Hadoop containers with status "Up".

**Access the Web UIs:**

* **NameNode UI**: [http://localhost:9870](http://localhost:9870)
  * Check "Datanodes" tab - should show 3 live nodes
  * Check "Overview" tab - should show capacity information
  
* **YARN ResourceManager UI**: [http://localhost:8088](http://localhost:8088)
  * Check "Nodes" tab - should show 3 active node managers
  * Check "Cluster Metrics" - should show available memory and cores

**Troubleshooting:**
* If DataNodes are missing, wait another 30 seconds and refresh
* Check logs: `docker compose logs namenode` or `docker compose logs datanode1`
* Ensure ports 9000, 9870, 8088 are not already in use

---

### Step 5: Install Python Dependencies

The Hadoop metrics exporter runs on your **host machine** (not in Docker) so it can access both Docker containers and expose metrics to Prometheus.

**Install required Python packages:**

```bash
pip install prometheus_client requests
```

Or use the requirements file:

```bash
pip install -r requirements.txt
```

**Why on the host?**
* Easier to modify and restart during development
* No need to rebuild Docker images
* Can access both localhost and Docker containers

---

### Step 6: Start the Hadoop Metrics Exporter

**Open a new terminal window** (keep it running) and execute:

**Windows (PowerShell):**
```powershell
python exporter.py
```

**Linux/Mac (Bash):**
```bash
python exporter.py
```

**Expected output:**
```
Hadoop metrics exporter listening on 0.0.0.0:9100
```

The exporter will:
* Connect to NameNode at `http://localhost:9870`
* Connect to ResourceManager at `http://localhost:8088`
* Scrape metrics every 5 seconds
* Expose metrics at `http://localhost:9100/metrics`

**Verify it's working:**

Open [http://localhost:9100/metrics](http://localhost:9100/metrics) in your browser. You should see Prometheus-formatted metrics like:

```
hdfs_capacity_total_bytes{cluster="test"} 1.234567e+11
hdfs_datanodes_live{cluster="test"} 3.0
yarn_memory_total_mb{cluster="test"} 8192.0
```

**Keep this terminal running!** The exporter must stay active for Prometheus to scrape metrics.

---

### Step 7: Start the Streaming Simulator and Monitoring Stack

In your **original terminal**, start the remaining services:

```bash
docker compose up -d fake-streaming prometheus grafana
```

**What's starting:**
* **fake-streaming**: Simulates Kafka + Spark metrics with realistic incident scenarios
* **prometheus**: Time-series database that scrapes metrics every 5 seconds
* **grafana**: Visualization and dashboard platform

**Wait 30-60 seconds** for services to initialize.

---

### Step 8: Verify All Services Are Running

Check the status of all containers:

```bash
docker compose ps
```

You should see **11 containers** running:
* 7 Hadoop services (namenode, 3 datanodes, resourcemanager, 3 nodemanagers)
* 1 fake-streaming
* 1 prometheus
* 1 grafana

---

### Step 9: Access Prometheus

Open Prometheus at [http://localhost:9090](http://localhost:9090)

**Verify Targets:**
1. Click **Status** → **Targets** in the top menu
2. You should see 2 targets:
   * `hadoop_exporter` (localhost:9100) - State: **UP**
   * `fake-streaming` (fake-streaming:9200) - State: **UP**

If targets are down:
* **hadoop_exporter**: Check that `python exporter.py` is still running
* **fake-streaming**: Wait 30 seconds and refresh

**Try a Query:**
1. Go to **Graph** tab
2. Enter: `kafka_consumer_lag`
3. Click **Execute**
4. Switch to **Graph** view to see the time-series

---

### Step 10: Access Grafana

Open Grafana at [http://localhost:3000](http://localhost:3000)

**Login credentials:**
* Username: `admin`
* Password: `admin`

(You may be prompted to change the password - you can skip this)

**Find the Dashboard:**
1. Click the **menu icon** (≡) in the top-left
2. Select **Dashboards**
3. Click on **"Big Data Observability - Hadoop & Streaming Pipeline"**

The dashboard is **automatically provisioned** - no manual setup needed!

---

### Step 11: Observe the Demo Phases

The streaming simulator cycles through **4 phases** every ~3-4 minutes:

| Phase | Description | Duration | What to Watch |
|-------|-------------|----------|---------------|
| **0 - Baseline** | System healthy | ~60s | Lag is stable, throughput matches ingestion |
| **1 - Load Spike** | Traffic increases | ~45s | Ingestion rises, lag starts growing |
| **2 - Incident** | Can't keep up | ~60s | Lag accumulates rapidly, CPU/memory spike |
| **3 - Recovery** | System stabilizes | ~45s | Lag drains, resources normalize |

**Watch the "Demo Phase" panel** at the top of the dashboard - it shows which phase you're in.

**During the Incident phase (Phase 2), observe:**
* Consumer lag shoots up (red threshold)
* Processing time increases
* Throughput decreases (can't keep up with ingestion)
* CPU and memory pressure rise
* Alerts fire in Prometheus

---

### Step 12: Explore Alerts

Go to Prometheus [http://localhost:9090/alerts](http://localhost:9090/alerts)

During **Phase 2 (Incident)**, you should see alerts firing:
* `KafkaConsumerLagHigh` or `KafkaConsumerLagCritical`
* `SparkProcessingTimeTooHigh`
* `SparkThroughputLow`
* `PipelineBottleneckDetected` (correlation alert)

These demonstrate how alerts **encode operational knowledge** - they fire when specific conditions indicate problems.

---

### Step 13: Run PromQL Queries

Navigate to Prometheus **Graph** tab and try these queries:

**Basic:**
```promql
kafka_consumer_lag
spark_processing_time_ms
hdfs_datanodes_live
```

**Calculations:**
```promql
# HDFS usage percentage
hdfs_capacity_used_bytes / hdfs_capacity_total_bytes * 100

# Bottleneck: when ingestion exceeds throughput
kafka_ingestion_rate - spark_throughput_records_per_sec

# Average processing time over 5 minutes
avg_over_time(spark_processing_time_ms[5m])
```

See the **PromQL Cheat Sheet** section below for more examples.

---

## 🎯 Success Checklist

After completing setup, verify:

- [ ] All 11 Docker containers are running (`docker compose ps`)
- [ ] Python exporter is running and accessible at http://localhost:9100/metrics
- [ ] NameNode UI shows 3 live DataNodes at http://localhost:9870
- [ ] YARN UI shows 3 active NodeManagers at http://localhost:8088
- [ ] Prometheus shows 2 UP targets at http://localhost:9090/targets
- [ ] Grafana dashboard loads at http://localhost:3000
- [ ] Demo phase cycles through 0 → 1 → 2 → 3
- [ ] Alerts fire during Phase 2 (Incident)

---

## 🛑 Stopping the Lab

When you're done, stop all services:

```bash
# Stop all containers
docker compose down

# Stop Python exporter (Ctrl+C in its terminal)
```

**To remove all data volumes (fresh start next time):**

```bash
docker compose down -v
```

This removes HDFS data, Prometheus metrics, and Grafana configuration.

---

## 📊 Metrics Explained

### Hadoop/YARN Metrics (from `exporter.py`)

| Metric | Meaning |
|--------|---------|
| `hdfs_capacity_total_bytes` | Total HDFS storage capacity |
| `hdfs_capacity_used_bytes` | Used HDFS storage |
| `hdfs_capacity_remaining_bytes` | Available HDFS storage |
| `hdfs_datanodes_live` | Number of healthy DataNodes |
| `hdfs_datanodes_dead` | Number of failed DataNodes |
| `yarn_apps_running` | Number of active YARN applications |
| `yarn_memory_total_mb` | Total YARN cluster memory |
| `yarn_memory_used_mb` | Allocated YARN memory |
| `yarn_cores_total` | Total YARN virtual cores |
| `yarn_cores_used` | Allocated YARN cores |
| `yarn_mapreduce_jobs_running` | Running MapReduce jobs |

### Streaming Pipeline Metrics (from `fake_streaming_exporter.py`)

| Metric | Meaning |
|--------|---------|
| `kafka_consumer_lag` | Messages waiting to be processed |
| `kafka_ingestion_rate` | Incoming messages per second |
| `spark_processing_time_ms` | Time to process a micro-batch |
| `spark_throughput_records_per_sec` | Processing capacity |
| `spark_executor_cpu_percent` | Executor CPU usage |
| `spark_executor_memory_percent` | Executor memory usage |
| `demo_phase` | Current scenario phase (0-3) |

---

## 🎭 Demo Phases (Streaming Simulation)

The fake streaming exporter cycles through **four realistic phases**:

| Phase | Duration | Behavior |
|-------|----------|----------|
| **0 - Baseline** | ~60s | System healthy, lag stable |
| **1 - Load Spike** | ~45s | Ingestion increases, lag starts growing |
| **2 - Incident** | ~60s | Processing can't keep up, lag accumulates rapidly |
| **3 - Recovery** | ~45s | System stabilizes, lag drains |

Watch the dashboard to observe:
* When **processing time ↑**, throughput ↓
* When **throughput < ingestion**, lag accumulates
* How **CPU/memory pressure** correlates with degraded performance
* How **alerts fire** when thresholds are crossed

---

## 🚨 Alert Rules

Alerts are defined in `prometheus/alerts.yml`:

* **KafkaConsumerLagHigh**: Lag > 5,000 messages
* **KafkaConsumerLagCritical**: Lag > 12,000 messages
* **SparkProcessingTimeTooHigh**: Processing > 1,500ms
* **SparkThroughputLow**: Throughput < 400 records/sec
* **SparkHighCPU**: CPU > 90%
* **SparkHighMemory**: Memory > 90%
* **PipelineBottleneckDetected**: Lag > 5,000 AND Processing > 1,500ms

View active alerts in Prometheus: [http://localhost:9090/alerts](http://localhost:9090/alerts)

---

## 📈 Using the Grafana Dashboard

The dashboard includes:

### 1. Overview Section
* Demo phase indicator
* System health (HDFS Up, YARN Up)
* Live DataNodes and running applications

### 2. Streaming Pipeline Section
* Kafka consumer lag (watch it grow during incidents)
* Kafka ingestion rate
* Spark processing time (increases under load)
* Spark throughput (decreases during incidents)
* CPU and memory usage

### 3. HDFS Storage Section
* Capacity usage percentage
* Storage trends over time

### 4. YARN Resource Management
* Memory and CPU allocation
* Available vs. used resources

### 5. Correlations & Diagnostics
* **Ingestion vs. Throughput**: Identifies bottlenecks when ingestion exceeds processing
* **Resource Pressure**: Shows CPU/memory correlation with performance

---

## 🎓 How to Explain This Lab (For Instructors)

### Key Teaching Points

1. **Observability vs. Monitoring**
   * Monitoring: "Is the system up?"
   * Observability: "Why is it slow? Where is the bottleneck?"

2. **Metric Correlation**
   * Show how multiple metrics tell a story
   * Example: High lag + high processing time + high CPU = overloaded executors

3. **Time-Series Analysis**
   * Use the dashboard to show cause → effect over time
   * Phase transitions clearly show system behavior changes

4. **Proactive Operations**
   * Alerts encode operational knowledge
   * They fire *before* users complain

5. **Universal Principles**
   * These patterns apply to any distributed system
   * Real-world Big Data stacks use identical metrics

### Suggested Lab Exercises

1. **Identify the Bottleneck**: During phase 2 (incident), have students identify which metric indicates the root cause
2. **Calculate Lag Growth Rate**: Measure how fast lag accumulates when throughput < ingestion
3. **Tune Alert Thresholds**: Modify `alerts.yml` to reduce false positives
4. **Add Custom Metrics**: Modify `fake_streaming_exporter.py` to add network I/O simulation

---

## 🧩 Real-World Mapping

| Lab Component | Real System Equivalent |
|---------------|------------------------|
| `kafka_consumer_lag` | Actual Kafka consumer group lag |
| `spark_processing_time_ms` | Spark micro-batch duration |
| `spark_throughput_records_per_sec` | Records processed per second |
| `hdfs_capacity_used_bytes` | HDFS storage used by data lake |
| `yarn_memory_used_mb` | YARN memory allocated to Spark executors |

**This is how production Big Data systems are monitored.**

---

## 📖 PromQL Cheat Sheet

### Where to Execute Queries

Navigate to **Prometheus UI** at [http://localhost:9090](http://localhost:9090):
* **Graph tab**: Execute queries and visualize results as graphs or tables
* **Alerts tab**: View active alerts and their expressions
* Use the query bar at the top to enter PromQL expressions

### Basic Queries

```promql
# Get current value of a metric
kafka_consumer_lag

# Get all instances of a metric with labels
hdfs_capacity_used_bytes{cluster="test"}

# Get metrics from a specific job
spark_processing_time_ms{job="fake-streaming"}
```

### Arithmetic Operations

```promql
# HDFS usage percentage
hdfs_capacity_used_bytes / hdfs_capacity_total_bytes * 100

# YARN memory usage percentage
yarn_memory_used_mb / yarn_memory_total_mb

# Available YARN cores
yarn_cores_total - yarn_cores_used

# Lag growth rate (messages per second)
rate(kafka_consumer_lag[5m])
```

### Time Range Queries

```promql
# Average over last 5 minutes
avg_over_time(spark_processing_time_ms[5m])

# Maximum in last 10 minutes
max_over_time(kafka_consumer_lag[10m])

# Minimum in last 1 hour
min_over_time(spark_throughput_records_per_sec[1h])

# Rate of change (per second average over 5 minutes)
rate(kafka_ingestion_rate[5m])

# Increase over time range
increase(kafka_consumer_lag[10m])
```

### Aggregation Functions

```promql
# Sum of all DataNode capacity
sum(hdfs_capacity_total_bytes)

# Average CPU across executors
avg(spark_executor_cpu_percent)

# Maximum memory usage
max(spark_executor_memory_percent)

# Count of live DataNodes
count(hdfs_datanodes_live)

# Group by label
sum by (cluster) (yarn_memory_used_mb)
```

### Comparison & Filtering

```promql
# Metrics above threshold
kafka_consumer_lag > 5000

# Metrics in range
spark_processing_time_ms > 1000 and spark_processing_time_ms < 2000

# Combine conditions
kafka_consumer_lag > 5000 or spark_throughput_records_per_sec < 400

# Filter by label
hdfs_capacity_used_bytes{cluster="test"}
```

### Useful Lab Queries

```promql
# Bottleneck detection: when ingestion exceeds throughput
kafka_ingestion_rate - spark_throughput_records_per_sec > 0

# HDFS free space in GB
hdfs_capacity_remaining_bytes / 1024 / 1024 / 1024

# YARN memory utilization percentage
(yarn_memory_used_mb / yarn_memory_total_mb) * 100

# Lag accumulation rate (messages per minute)
rate(kafka_consumer_lag[1m]) * 60

# Processing efficiency: throughput vs CPU
spark_throughput_records_per_sec / spark_executor_cpu_percent

# Critical condition: high lag AND slow processing
(kafka_consumer_lag > 10000) and (spark_processing_time_ms > 2000)

# Resource pressure indicator
(spark_executor_cpu_percent + spark_executor_memory_percent) / 2

# Predict when HDFS will be full (linear extrapolation)
predict_linear(hdfs_capacity_used_bytes[1h], 3600 * 24)
```

### Functions Cheat Sheet

| Function | Purpose | Example |
|----------|---------|---------|
| `rate()` | Per-second rate of increase | `rate(kafka_consumer_lag[5m])` |
| `increase()` | Total increase over time range | `increase(kafka_consumer_lag[10m])` |
| `avg_over_time()` | Average over time window | `avg_over_time(spark_processing_time_ms[5m])` |
| `sum()` | Sum across series | `sum(hdfs_capacity_total_bytes)` |
| `avg()` | Average across series | `avg(spark_executor_cpu_percent)` |
| `max()` | Maximum value | `max(kafka_consumer_lag)` |
| `min()` | Minimum value | `min(spark_throughput_records_per_sec)` |
| `count()` | Number of series | `count(hdfs_datanodes_live)` |
| `topk()` | Top K series | `topk(3, yarn_memory_used_mb)` |
| `bottomk()` | Bottom K series | `bottomk(2, spark_throughput_records_per_sec)` |
| `predict_linear()` | Linear prediction | `predict_linear(hdfs_capacity_used_bytes[1h], 3600)` |
| `delta()` | Difference between first and last | `delta(kafka_consumer_lag[5m])` |
| `deriv()` | Per-second derivative | `deriv(kafka_consumer_lag[5m])` |

### Time Units

* `s` - seconds
* `m` - minutes  
* `h` - hours
* `d` - days
* `w` - weeks
* `y` - years

Examples: `[5m]`, `[1h]`, `[7d]`

### Pro Tips

1. **Use the Graph tab** to visualize time-series data
2. **Switch to Console tab** for instant values
3. **Use Ctrl+Space** in the query bar for autocomplete
4. **Click metrics in Graph legend** to show/hide series
5. **Add multiple queries** in Grafana to compare metrics side-by-side

### Learn More

* **Official PromQL Guide**: [https://prometheus.io/docs/prometheus/latest/querying/basics/](https://prometheus.io/docs/prometheus/latest/querying/basics/)
* **Query Functions**: [https://prometheus.io/docs/prometheus/latest/querying/functions/](https://prometheus.io/docs/prometheus/latest/querying/functions/)
* **Query Examples**: [https://prometheus.io/docs/prometheus/latest/querying/examples/](https://prometheus.io/docs/prometheus/latest/querying/examples/)

---

## 🔧 Customization

### Adjust Demo Phase Durations

Edit `fake-streaming/fake_streaming_exporter.py`:

```python
PHASES = [
    ("baseline",   120),  # Increase to 2 minutes
    ("load_spike", 60),
    ("incident",   90),
    ("recovery",   60),
]
```

### Change Alert Thresholds

Edit `prometheus/alerts.yml`:

```yaml
- alert: KafkaConsumerLagHigh
  expr: kafka_consumer_lag > 8000  # Raise threshold
  for: 60s                          # Require 1 minute sustained
```

### Add More DataNodes

Edit `docker-compose.yml` to add `datanode4`, `datanode5`, etc.

---

## 🛠 Troubleshooting

### Hadoop Cluster Not Starting
* Check logs: `docker compose logs namenode`
* Ensure ports 9000, 9870, 8088 are not in use
* Increase Docker memory allocation to 8GB+

### Exporter Connection Errors
* Verify Hadoop services are running: `docker compose ps`
* Check NameNode is accessible: `curl http://localhost:9870`
* Ensure exporter is using correct URLs (localhost, not container names)

### Grafana Dashboard Empty
* Verify Prometheus is scraping: [http://localhost:9090/targets](http://localhost:9090/targets)
* Check all targets show "UP"
* Refresh Grafana dashboard (Ctrl+R)

### High Resource Usage
* Stop unneeded services: `docker compose stop datanode3 nodemanager3`
* Reduce memory limits in `docker-compose.yml`

---

## 📚 Learning Resources

### Prometheus & Grafana
* [Prometheus Documentation](https://prometheus.io/docs/)
* [PromQL Basics](https://prometheus.io/docs/prometheus/latest/querying/basics/)
* [Grafana Dashboards](https://grafana.com/docs/grafana/latest/dashboards/)

### Hadoop Ecosystem
* [Hadoop Documentation](https://hadoop.apache.org/docs/)
* [YARN Architecture](https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/YARN.html)

### Kafka & Spark
* [Kafka Consumer Lag](https://kafka.apache.org/documentation/#monitoring)
* [Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)

---

## 🔁 Extensions & Next Steps

1. **Add Alertmanager**: Configure Slack/email notifications for alerts
2. **Real Hadoop Jobs**: Run actual MapReduce jobs and observe metrics
3. **Custom Exporters**: Write exporters for other services
4. **Distributed Tracing**: Add Jaeger to correlate traces with metrics
5. **Replace Simulations**: Use real Kafka and Spark clusters

---

## 📝 License

This lab is provided for educational purposes. Feel free to use, modify, and share with attribution.

---

## 🙋 Support

If you encounter issues:
1. Check the troubleshooting section above
2. Review container logs: `docker compose logs <service-name>`
3. Verify system requirements are met

---

## 📌 Key Takeaway

> **Observability is not about collecting metrics - it's about understanding system behavior.**

This lab teaches you to **reason about distributed systems at scale** using the same tools and techniques used by engineers at companies like Netflix, Uber, and Airbnb.

You're learning how to ask the right questions and find the right answers when systems fail.
