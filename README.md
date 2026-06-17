![Python Version](https://img.shields.io/badge/python-3.8%2B-blue?style=for-the-badge&logo=python)
![License](https://img.shields.io/badge/license-MIT-green?style=for-the-badge)
![Platform](https://img.shields.io/badge/platform-windows%20%7C%20linux%20%7C%20macos-lightgrey?style=for-the-badge)
# 🚀 Asynchronous System Architecture Telemetry Engine

An enterprise-grade, multithreaded system monitoring solution built in Python. This engine captures high-fidelity hardware metrics asynchronously, enforces thread-safe persistence into a local SQLite database, and exposes a real-time CLI analytics dashboard.

---

## ⚡ Key Architecture Features

*   **Asynchronous Telemetry Stream:** Utilizes a dedicated background worker daemon (`threading.Thread`) to continuously sample hardware state without blocking the main runtime or UI rendering.
*   **Thread-Safe Persistence Layer:** Employs mutual exclusion primitives (`threading.Lock`) over a localized SQLite3 schema to guarantee ACID compliance and prevent race conditions during heavy concurrent I/O operations.
*   **High-Fidelity Metric Collection:** Hooks directly into OS-level sub-systems via `psutil` to extract core metrics:
    *   CPU utilization dynamics & current clock frequency.
    *   Volumetric RAM allocation percentages.
    *   Storage I/O saturation analytics.
    *   Delta network throughput (Bytes sent/received per sampling interval).
*   **Analytical Reporting Engine:** Capable of compiling micro-snapshots of recent performance metrics and exporting structured telemetry files in `.json` format for external parsing.

---

## 📂 Project Structure & Source Code

To implement this project on your GitHub profile, create the following files in your repository:

### 1. `requirements.txt`
```text
psutil==5.9.8
tabulate==0.9.0
```

### 2. `system_monitor.py`
```python
#!/usr/bin/env python3
"""
Advanced System Performance Monitor & Analytics Engine
Author: MaxiStyle (or your name/alias)
Version: 1.0.0
Description: A production-ready, multithreaded system monitoring tool that 
             captures high-fidelity hardware metrics, processes them asynchronously,
             and exports analytical reports.
"""

import os
import sys
import time
import json
import sqlite3
import threading
from datetime import datetime
from typing import Dict, List, Any
import psutil
from tabulate import tabulate

# Configuration Constants
DB_NAME = "system_metrics.db"
EXPORT_DIR = "reports"
MONITOR_INTERVAL = 2.0  # seconds


class MetricsDatabase:
    """Handles all persistent storage operations using SQLite with thread safety."""
    
    def __init__(self, db_path: str = DB_NAME):
        self.db_path = db_path
        self._lock = threading.Lock()
        self.initialize_database()

    def initialize_database(self) -> None:
        with self._lock:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS system_logs (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp TEXT NOT NULL,
                        cpu_usage REAL,
                        cpu_frequency REAL,
                        ram_usage REAL,
                        disk_usage REAL,
                        net_sent INTEGER,
                        net_recv INTEGER
                    )
                """)
                conn.commit()

    def insert_metrics(self, data: Dict[str, Any]) -> None:
        with self._lock:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO system_logs 
                    (timestamp, cpu_usage, cpu_frequency, ram_usage, disk_usage, net_sent, net_recv)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (
                    data['timestamp'], data['cpu_usage'], data['cpu_frequency'],
                    data['ram_usage'], data['disk_usage'], data['net_sent'], data['net_recv']
                ))
                conn.commit()

    def fetch_analytics(self, limit: int = 10) -> List[tuple]:
        with self._lock:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT timestamp, cpu_usage, ram_usage, disk_usage 
                    FROM system_logs 
                    ORDER BY id DESC LIMIT ?
                """, (limit,))
                return cursor.fetchall()


class PerformanceMonitor:
    """Core engine responsible for metrics collection and asynchronous processing."""
    
    def __init__(self, database: MetricsDatabase):
        self.db = database
        self.is_running = False
        self._worker_thread = None
        
        # Initial network baselines
        net_io = psutil.net_io_counters()
        self.last_net_sent = net_io.bytes_sent
        self.last_net_recv = net_io.bytes_recv

    def collect_hardware_metrics(self) -> Dict[str, Any]:
        """Gathers real-time hardware utilization data."""
        net_io = psutil.net_io_counters()
        
        # Calculate delta speed
        sent_speed = net_io.bytes_sent - self.last_net_sent
        recv_speed = net_io.bytes_recv - self.last_net_recv
        
        # Update baselines
        self.last_net_sent = net_io.bytes_sent
        self.last_net_recv = net_io.bytes_recv

        cpu_freq = psutil.cpu_freq()
        current_freq = cpu_freq.current if cpu_freq else 0.0

        return {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "cpu_usage": psutil.cpu_percentage(interval=None),
            "cpu_frequency": round(current_freq, 2),
            "ram_usage": psutil.virtual_memory().percent,
            "disk_usage": psutil.disk_usage('/').percent,
            "net_sent": sent_speed,
            "net_recv": recv_speed
        }

    def _telemetry_loop(self) -> None:
        """Internal background loop for thread execution."""
        psutil.cpu_percentage(interval=None)
        time.sleep(0.5)
        
        while self.is_running:
            try:
                metrics = self.collect_hardware_metrics()
                self.db.insert_metrics(metrics)
                time.sleep(MONITOR_INTERVAL)
            except Exception as e:
                print(f"\n[ERROR] Telemetry worker encountered an error: {e}", file=sys.stderr)

    def start(self) -> None:
        """Starts the background telemetry collection thread."""
        if not self.is_running:
            self.is_running = True
            self._worker_thread = threading.Thread(target=self._telemetry_loop, daemon=True)
            self._worker_thread.start()
            print("[INFO] Background telemetry service initiated successfully.")

    def stop(self) -> None:
        """Gracefully terminates the collection thread."""
        if self.is_running:
            self.is_running = False
            if self._worker_thread:
                self._worker_thread.join(timeout=3.0)
            print("[INFO] Telemetry service stopped cleanly.")


class ReportGenerator:
    """Generates analytical reports from the stored historical data."""
    
    def __init__(self, database: MetricsDatabase):
        self.db = database
        if not os.path.exists(EXPORT_DIR):
            os.makedirs(EXPORT_DIR)

    def export_json_report(self) -> str:
        """Exports the latest 50 logs into a formatted JSON report."""
        logs = self.db.fetch_analytics(limit=50)
        report_data = []
        for log in logs:
            report_data.append({
                "timestamp": log[0],
                "cpu_usage_pct": log[1],
                "ram_usage_pct": log[2],
                "disk_usage_pct": log[3]
            })
        
        filename = f"{EXPORT_DIR}/report_{int(time.time())}.json"
        with open(filename, 'w') as f:
            json.dump(report_data, f, indent=4)
        return filename


def display_dashboard(db: MetricsDatabase) -> None:
    """Renders a clean, updating CLI dashboard using tabulate."""
    os.system('cls' if os.name == 'nt' else 'clear')
    print("=" * 65)
    print("       CORE TELEMETRY ENGINE - REAL-TIME DASHBOARD")
    print("=" * 65)
    
    recent_data = db.fetch_analytics(limit=8)
    if not recent_data:
        print("\n[Waiting for incoming telemetry stream...]")
        return

    headers = ["Timestamp", "CPU (%)", "RAM (%)", "Storage (%)"]
    print(tabulate(recent_data, headers=headers, tablefmt="fancy_grid"))
    print("\n[Controls]: 'Ctrl+C' to Exit")


def main():
    db = MetricsDatabase()
    monitor = PerformanceMonitor(db)
    
    monitor.start()

    try:
        while True:
            display_dashboard(db)
            time.sleep(MONITOR_INTERVAL)
    except KeyboardInterrupt:
        print("\n[WARN] Interruption detected. Initiating teardown sequence...")
    finally:
        monitor.stop()
        print("[INFO] System offline. Application terminated safely.")


if __name__ == "__main__":
    main()
```

---

## 🛠️ System Architecture Components

| Component | Responsibility | Technical Stack |
| :--- | :--- | :--- |
| `MetricsDatabase` | Manages persistent storage, connection lifecycles, and thread-locking mechanisms. | `sqlite3`, `threading.Lock` |
| `PerformanceMonitor` | Samples real-time hardware status and calculates data differentials (network speed). | `psutil`, `time` |
| `ReportGenerator` | Queries historical metrics to generate portable data structures. | `json`, `os` |
| `Dashboard CLI` | Renders a human-readable, auto-updating administrative terminal panel. | `tabulate` |

---

## 📥 Installation & Setup

### Prerequisites
Ensure you have Python 3.8+ installed on your environment.

1. **Clone the repository:**
   ```bash
   git clone https://github.com/YOUR-GITHUB-USERNAME/telemetry-monitor-engine.git
   cd telemetry-monitor-engine
   ```

2. **Install production dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Execute the Core Engine:**
   ```bash
   python system_monitor.py
   ```

---

## 📑 License & Contribution

This project is open-source and available under the **MIT License**. Contributions focusing on extending telemetry data vectors (e.g., core-specific thermal tracking or GPU profiling) are highly encouraged.

Developed with 💻 and Python.
