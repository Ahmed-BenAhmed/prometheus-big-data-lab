import time
import random
from prometheus_client import Gauge, start_http_server

# Kafka-like
kafka_consumer_lag = Gauge("kafka_consumer_lag", "Simulated Kafka consumer lag (messages)")
kafka_ingestion_rate = Gauge("kafka_ingestion_rate", "Simulated Kafka ingestion rate (messages/sec)")

# Spark-like
spark_processing_time_ms = Gauge("spark_processing_time_ms", "Simulated Spark micro-batch processing time (ms)")
spark_throughput_rps = Gauge("spark_throughput_records_per_sec", "Simulated Spark throughput (records/sec)")
spark_executor_cpu = Gauge("spark_executor_cpu_percent", "Simulated Spark executor CPU usage (%)")
spark_executor_memory = Gauge("spark_executor_memory_percent", "Simulated Spark executor memory usage (%)")

# Phase indicator for Grafana annotations/dashboards
demo_phase = Gauge(
    "demo_phase",
    "Demo phase: 0=baseline,1=load_spike,2=incident,3=recovery"
)

# Internal state
lag = 0

# Phase schedule (seconds)
PHASES = [
    ("baseline",   60),
    ("load_spike", 45),
    ("incident",   60),
    ("recovery",   45),
]
phase_start_ts = time.time()
phase_index = 0

def current_phase():
    global phase_start_ts, phase_index
    now = time.time()

    # advance phase when time elapsed
    name, dur = PHASES[phase_index]
    if now - phase_start_ts >= dur:
        phase_index = (phase_index + 1) % len(PHASES)
        phase_start_ts = now
        name, dur = PHASES[phase_index]

    return phase_index, PHASES[phase_index][0]

def simulate_metrics():
    global lag

    p_idx, p_name = current_phase()
    demo_phase.set(p_idx)

    # Phase-based baselines
    if p_name == "baseline":
        ingestion_base = 900
        proc_base = (350, 650)
        thr_base = (850, 1200)
        cpu_base = (35, 60)
        mem_base = (35, 60)
        spike_chance = 0.20

    elif p_name == "load_spike":
        ingestion_base = 1400
        proc_base = (600, 1200)
        thr_base = (650, 950)
        cpu_base = (60, 85)
        mem_base = (55, 80)
        spike_chance = 0.35

    elif p_name == "incident":
        ingestion_base = 1600
        proc_base = (1200, 2400)
        thr_base = (250, 650)
        cpu_base = (80, 98)
        mem_base = (75, 95)
        spike_chance = 0.55

    else:  # recovery
        ingestion_base = 1000
        proc_base = (500, 900)
        thr_base = (700, 1100)
        cpu_base = (45, 75)
        mem_base = (45, 75)
        spike_chance = 0.25

    # Random ingestion noise
    ingestion = ingestion_base + random.randint(-150, 250)
    ingestion = max(ingestion, 200)
    kafka_ingestion_rate.set(ingestion)

    # Spikes inside phases (frequent but controlled)
    spike = random.random() < spike_chance

    if spike:
        processing_time = random.randint(max(proc_base[0], 1200), max(proc_base[1], 2800))
        throughput = random.randint(200, min(thr_base[1], 600))
        cpu = random.randint(max(cpu_base[0], 85), 98)
        memory = random.randint(max(mem_base[0], 80), 95)
        lag += random.randint(600, 1800)
    else:
        processing_time = random.randint(proc_base[0], proc_base[1])
        throughput = random.randint(thr_base[0], thr_base[1])
        cpu = random.randint(cpu_base[0], cpu_base[1])
        memory = random.randint(mem_base[0], mem_base[1])

        # Lag drains in baseline/recovery, slower drain in spike/incident
        drain = 700 if p_name in ("baseline", "recovery") else 350
        lag = max(lag - random.randint(int(drain*0.5), drain), 0)

    spark_processing_time_ms.set(processing_time)
    spark_throughput_rps.set(throughput)
    spark_executor_cpu.set(cpu)
    spark_executor_memory.set(memory)
    kafka_consumer_lag.set(lag)

def main():
    start_http_server(9200, addr="0.0.0.0")
    print("Fake Kafka+Spark exporter running on 0.0.0.0:9200")

    while True:
        simulate_metrics()
        time.sleep(5)

if __name__ == "__main__":
    main()
