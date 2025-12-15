import time
import requests
from prometheus_client import Counter, Gauge, Histogram, start_http_server

NAMENODE_HOST = "http://localhost:9870"
RESOURCEMANAGER_HOST = "http://localhost:8088"

# Logical cluster name for labeling metrics (useful for dashboards)
CLUSTER = "test"


exporter_scrape_duration_seconds = Histogram(
    "hadoop_exporter_scrape_duration_seconds",
    "Time spent scraping Hadoop endpoints"
)
exporter_errors_total = Counter(
    "hadoop_exporter_errors_total",
    "Total errors while scraping Hadoop endpoints",
    ["component"]
)
# Add a `cluster` label to metrics so dashboards can group by cluster name
hdfs_up = Gauge("hdfs_up", "1 if NameNode metrics scrape succeeded else 0", ["cluster"])
yarn_up = Gauge("yarn_up", "1 if ResourceManager metrics scrape succeeded else 0", ["cluster"])
hdfs_capacity_total_bytes = Gauge(
    "hdfs_capacity_total_bytes",
    "Total HDFS capacity in bytes",
    ["cluster"],
)
hdfs_capacity_used_bytes = Gauge(
    "hdfs_capacity_used_bytes",
    "Used HDFS capacity in bytes",
    ["cluster"],
)
hdfs_capacity_remaining_bytes = Gauge(
    "hdfs_capacity_remaining_bytes",
    "Remaining HDFS capacity in bytes",
    ["cluster"],
)
hdfs_datanodes_live = Gauge("hdfs_datanodes_live", "Number of live DataNodes", ["cluster"])
hdfs_datanodes_dead = Gauge("hdfs_datanodes_dead", "Number of dead DataNodes", ["cluster"])

yarn_apps_running = Gauge("yarn_apps_running", "Number of running YARN applications", ["cluster"])
yarn_memory_total_mb = Gauge("yarn_memory_total_mb", "Total YARN memory in MB", ["cluster"])
yarn_memory_used_mb = Gauge("yarn_memory_used_mb", "Used YARN memory in MB", ["cluster"])
yarn_cores_total = Gauge("yarn_cores_total", "Total YARN virtual cores", ["cluster"])
yarn_cores_used = Gauge("yarn_cores_used", "Used YARN virtual cores", ["cluster"])

yarn_mr_jobs_running = Gauge(
    "yarn_mapreduce_jobs_running",
    "Number of running MapReduce jobs (apps with type=MAPREDUCE)",
    ["cluster"],
)


def collect_hdfs_metrics():
    with exporter_scrape_duration_seconds.time():
        try:
            resp = requests.get(
                f"{NAMENODE_HOST}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState",
                timeout=5,
            )
            resp.raise_for_status()
            data = resp.json()
            beans = data.get("beans", [])
            if not beans:
                hdfs_up.set(0)
                exporter_errors_total.labels("hdfs").inc()
                return
            fs = beans[0]

            hdfs_capacity_total_bytes.labels(CLUSTER).set(fs.get("CapacityTotal", 0))
            hdfs_capacity_used_bytes.labels(CLUSTER).set(fs.get("CapacityUsed", 0))
            hdfs_capacity_remaining_bytes.labels(CLUSTER).set(fs.get("CapacityRemaining", 0))
            hdfs_datanodes_live.labels(CLUSTER).set(fs.get("NumLiveDataNodes", 0))
            hdfs_datanodes_dead.labels(CLUSTER).set(fs.get("NumDeadDataNodes", 0))
            hdfs_up.labels(CLUSTER).set(1)
        except Exception as e:
            hdfs_up.labels(CLUSTER).set(0)
            exporter_errors_total.labels("hdfs").inc()
            print("Error collecting HDFS metrics:", e)


def collect_yarn_cluster_metrics():
    with exporter_scrape_duration_seconds.time():
        try:
            resp = requests.get(f"{RESOURCEMANAGER_HOST}/ws/v1/cluster/metrics", timeout=5)
            resp.raise_for_status()
            if not resp.ok:
                yarn_up.set(0)
                exporter_errors_total.labels("yarn").inc()
                return
            data = resp.json().get("clusterMetrics", {})
            yarn_apps_running.labels(CLUSTER).set(data.get("appsRunning", 0))
            yarn_memory_total_mb.labels(CLUSTER).set(data.get("totalMB", 0))
            yarn_memory_used_mb.labels(CLUSTER).set(data.get("allocatedMB", 0))
            yarn_cores_total.labels(CLUSTER).set(data.get("totalVirtualCores", 0))
            yarn_cores_used.labels(CLUSTER).set(data.get("allocatedVirtualCores", 0))
            yarn_up.labels(CLUSTER).set(1)
        except Exception as e:
            yarn_up.labels(CLUSTER).set(0)
            exporter_errors_total.labels("yarn").inc()
            print("Error collecting YARN metrics:", e)


def collect_yarn_apps_metrics():
    try:
        resp = requests.get(
            f"{RESOURCEMANAGER_HOST}/ws/v1/cluster/apps?state=RUNNING",
            timeout=5,
        )
        data = resp.json()
        apps = data.get("apps", {}).get("app", []) or []

        mr_running = 0
        for app in apps:
            if app.get("applicationType", "").upper() == "MAPREDUCE":
                mr_running += 1

        yarn_mr_jobs_running.labels(CLUSTER).set(mr_running)
    except Exception as e:
        print("Error collecting YARN apps metrics:", e)


def main():
    start_http_server(9100, addr="0.0.0.0")
    print("Hadoop metrics exporter listening on 0.0.0.0:9100")

    while True:
        collect_hdfs_metrics()
        collect_yarn_cluster_metrics()
        collect_yarn_apps_metrics()
        time.sleep(5)


if __name__ == "__main__":
    main()
