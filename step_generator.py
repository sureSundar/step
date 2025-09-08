#!/usr/bin/env python3
"""
Linux STEP Generator
Monitors system events and generates STEP messages
"""

import json
import time
import uuid
import psutil
import socket
import subprocess
import threading
from pathlib import Path
from datetime import datetime, timezone
import requests

class LinuxStepGenerator:
    def __init__(self, step_bus_url=None):
        self.step_bus_url = step_bus_url or "http://localhost:8080/step"
        self.hostname = socket.gethostname()
        self.ip = self.get_local_ip()
        self.running = False
        
    def get_local_ip(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except:
            return "127.0.0.1"
    
    def create_step(self, event_type, description=None, space_extra=None, psychology=None):
        """Create a STEP message"""
        step = {
            "id": str(uuid.uuid4()),
            "time": {
                "start": int(time.time() * 1000)  # milliseconds
            },
            "event": {
                "type": event_type
            },
            "space": {
                "hostname": self.hostname,
                "ip": self.ip
            }
        }
        
        if description:
            step["event"]["description"] = description
            
        if space_extra:
            step["space"].update(space_extra)
            
        if psychology:
            step["psychology"] = psychology
            
        return step
    
    def publish_step(self, step):
        """Publish STEP to bus or print to console"""
        print(f"STEP: {json.dumps(step, indent=2)}")
        
        if self.step_bus_url:
            try:
                requests.post(self.step_bus_url, json=step, timeout=1)
            except:
                pass  # Fail silently if bus unavailable
    
    def monitor_cpu(self):
        """Monitor CPU usage"""
        while self.running:
            cpu_percent = psutil.cpu_percent(interval=5)
            
            if cpu_percent > 80:
                psychology = {"valence": -0.3, "intensity": 0.7}  # stressed system
                step = self.create_step(
                    "system.cpu.high",
                    f"CPU usage at {cpu_percent}%",
                    {"cpu_percent": cpu_percent},
                    psychology
                )
                self.publish_step(step)
            
            time.sleep(5)
    
    def monitor_memory(self):
        """Monitor memory usage"""
        while self.running:
            memory = psutil.virtual_memory()
            
            if memory.percent > 85:
                psychology = {"valence": -0.4, "intensity": 0.8}  # memory pressure
                step = self.create_step(
                    "system.memory.high",
                    f"Memory usage at {memory.percent}%",
                    {"memory_percent": memory.percent},
                    psychology
                )
                self.publish_step(step)
            
            time.sleep(10)
    
    def monitor_disk(self):
        """Monitor disk I/O"""
        prev_io = psutil.disk_io_counters()
        
        while self.running:
            time.sleep(5)
            current_io = psutil.disk_io_counters()
            
            if current_io:
                read_bytes = current_io.read_bytes - prev_io.read_bytes
                write_bytes = current_io.write_bytes - prev_io.write_bytes
                
                if read_bytes > 50 * 1024 * 1024 or write_bytes > 50 * 1024 * 1024:  # 50MB
                    step = self.create_step(
                        "system.disk.io.high",
                        f"Heavy disk I/O: {read_bytes//1024//1024}MB read, {write_bytes//1024//1024}MB write"
                    )
                    self.publish_step(step)
                
                prev_io = current_io
    
    def monitor_network(self):
        """Monitor network activity"""
        prev_net = psutil.net_io_counters()
        
        while self.running:
            time.sleep(3)
            current_net = psutil.net_io_counters()
            
            bytes_sent = current_net.bytes_sent - prev_net.bytes_sent
            bytes_recv = current_net.bytes_recv - prev_net.bytes_recv
            
            if bytes_sent > 10 * 1024 * 1024 or bytes_recv > 10 * 1024 * 1024:  # 10MB
                step = self.create_step(
                    "system.network.traffic.high",
                    f"High network: {bytes_sent//1024//1024}MB sent, {bytes_recv//1024//1024}MB recv"
                )
                self.publish_step(step)
            
            prev_net = current_net
    
    def monitor_processes(self):
        """Monitor process creation/termination"""
        known_pids = set(psutil.pids())
        
        while self.running:
            time.sleep(2)
            current_pids = set(psutil.pids())
            
            # New processes
            new_pids = current_pids - known_pids
            for pid in new_pids:
                try:
                    proc = psutil.Process(pid)
                    step = self.create_step(
                        "system.process.start",
                        f"Process started: {proc.name()}",
                        {"pid": pid, "process_name": proc.name()}
                    )
                    self.publish_step(step)
                except:
                    pass
            
            # Terminated processes
            dead_pids = known_pids - current_pids
            for pid in dead_pids:
                step = self.create_step(
                    "system.process.end",
                    f"Process terminated: PID {pid}",
                    {"pid": pid}
                )
                self.publish_step(step)
            
            known_pids = current_pids
    
    def monitor_file_system(self):
        """Monitor file system events using inotify"""
        try:
            import pyinotify
            
            class FileEventHandler(pyinotify.ProcessEvent):
                def __init__(self, step_gen):
                    self.step_gen = step_gen
                
                def process_IN_CREATE(self, event):
                    step = self.step_gen.create_step(
                        "fs.file.create",
                        f"File created: {event.pathname}",
                        {"path": event.pathname}
                    )
                    self.step_gen.publish_step(step)
                
                def process_IN_DELETE(self, event):
                    step = self.step_gen.create_step(
                        "fs.file.delete",
                        f"File deleted: {event.pathname}",
                        {"path": event.pathname}
                    )
                    self.step_gen.publish_step(step)
                
                def process_IN_MODIFY(self, event):
                    if not event.dir:  # Only files, not directories
                        step = self.step_gen.create_step(
                            "fs.file.modify",
                            f"File modified: {event.pathname}",
                            {"path": event.pathname}
                        )
                        self.step_gen.publish_step(step)
            
            wm = pyinotify.WatchManager()
            handler = FileEventHandler(self)
            notifier = pyinotify.Notifier(wm, handler)
            
            # Watch home directory
            home_dir = str(Path.home())
            wm.add_watch(home_dir, pyinotify.IN_CREATE | pyinotify.IN_DELETE | pyinotify.IN_MODIFY, rec=True)
            
            while self.running:
                if notifier.check_events(timeout=1000):
                    notifier.read_events()
                    notifier.process_events()
                    
        except ImportError:
            print("pyinotify not available - file system monitoring disabled")
            while self.running:
                time.sleep(1)
    
    def monitor_user_activity(self):
        """Monitor user login/logout events"""
        while self.running:
            try:
                # Check who command for active users
                result = subprocess.run(['who'], capture_output=True, text=True)
                users = result.stdout.strip().split('\n') if result.stdout.strip() else []
                
                if users and users != ['']:
                    psychology = {"valence": 0.2, "intensity": 0.3}  # user active
                    step = self.create_step(
                        "system.user.active",
                        f"Active users: {len(users)}",
                        {"user_count": len(users)},
                        psychology
                    )
                    self.publish_step(step)
            except:
                pass
            
            time.sleep(30)
    
    def start(self):
        """Start all monitors"""
        self.running = True
        
        # Startup STEP
        startup_step = self.create_step(
            "system.step_generator.start",
            f"STEP Generator started on {self.hostname}",
            psychology={"valence": 0.5, "intensity": 0.4}
        )
        self.publish_step(startup_step)
        
        # Start monitor threads
        monitors = [
            threading.Thread(target=self.monitor_cpu, daemon=True),
            threading.Thread(target=self.monitor_memory, daemon=True),
            threading.Thread(target=self.monitor_disk, daemon=True),
            threading.Thread(target=self.monitor_network, daemon=True),
            threading.Thread(target=self.monitor_processes, daemon=True),
            threading.Thread(target=self.monitor_file_system, daemon=True),
            threading.Thread(target=self.monitor_user_activity, daemon=True),
        ]
        
        for monitor in monitors:
            monitor.start()
        
        print(f"STEP Generator running on {self.hostname} ({self.ip})")
        print("Press Ctrl+C to stop...")
        
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        """Stop all monitors"""
        self.running = False
        
        # Shutdown STEP
        shutdown_step = self.create_step(
            "system.step_generator.stop",
            f"STEP Generator stopped on {self.hostname}",
            psychology={"valence": 0.0, "intensity": 0.2}
        )
        self.publish_step(shutdown_step)
        
        print("\nSTEP Generator stopped")

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Linux STEP Generator")
    parser.add_argument("--bus-url", help="STEP-BUS URL (default: console output)")
    args = parser.parse_args()
    
    generator = LinuxStepGenerator(args.bus_url)
    generator.start()
