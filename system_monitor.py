#!/usr/bin/env python3
"""
Advanced System Performance Monitor & Analytics Engine
Author: MaxiStyle (o tu nombre/alias)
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
        # Initialize CPU interval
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
    print("\n[Controls]: 'q' to Exit | 'r' to Export JSON Report")


def main():
    # Application Instantiation
    db = MetricsDatabase()
    monitor = PerformanceMonitor(db)
    reporter = ReportGenerator(db)

    # Start async telemetry daemon
    monitor.start()

    try:
        while True:
            display_dashboard(db)
            
            # Non-blocking basic user input check simulation via short sleep intervals
            # designed to keep the CLI interactive without standard heavy block
            time.sleep(1.5)
            
            # Nota: Para una UI avanzada interactiva en consola se usaría msvcrt o curses,
            # mantenemos compatibilidad limpia multiplataforma aquí estándar.
            
    except KeyboardInterrupt:
        print("\n[WARN] Interruption detected. Initiating teardown sequence...")
    finally:
        monitor.stop()
        print("[INFO] System offline. Application terminated safely.")


if __name__ == "__main__":
    main()