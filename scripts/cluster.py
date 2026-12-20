#!/usr/bin/env python3
import os
import sys
import time
import signal
import subprocess
import json

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BIN_DIR = os.path.join(BASE_DIR, "bin")
DATA_DIR = os.path.join(BASE_DIR, "data")
STATE_FILE = os.path.join(BASE_DIR, ".cluster_state.json")

NODES = {
    "coordinator": {
        "bin": os.path.join(BIN_DIR, "coordinator"),
        "args": ["-port=8000", "-lease-ms=2000"],
        "port": 8000
    },
    "broker-1": {
        "bin": os.path.join(BIN_DIR, "broker"),
        "args": ["-id=broker-1", "-host=127.0.0.1", "-port=9091", f"-data-dir={DATA_DIR}", "-coordinator=127.0.0.1:8000"],
        "port": 9091
    },
    "broker-2": {
        "bin": os.path.join(BIN_DIR, "broker"),
        "args": ["-id=broker-2", "-host=127.0.0.1", "-port=9092", f"-data-dir={DATA_DIR}", "-coordinator=127.0.0.1:8000"],
        "port": 9092
    },
    "broker-3": {
        "bin": os.path.join(BIN_DIR, "broker"),
        "args": ["-id=broker-3", "-host=127.0.0.1", "-port=9093", f"-data-dir={DATA_DIR}", "-coordinator=127.0.0.1:8000"],
        "port": 9093
    }
}

def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}

def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)

def is_pid_alive(pid):
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False

def start_node(name):
    state = load_state()
    if name in state and is_pid_alive(state[name]):
        print(f"[{name}] Already running (PID {state[name]})")
        return state[name]

    info = NODES[name]
    log_dir = os.path.join(BASE_DIR, "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_file = open(os.path.join(log_dir, f"{name}.log"), "a")

    proc = subprocess.Popen([info["bin"]] + info["args"], stdout=log_file, stderr=subprocess.STDOUT, start_new_session=True)
    state[name] = proc.pid
    save_state(state)
    print(f"✓ Started {name} (PID {proc.pid}) on port {info['port']}")
    return proc.pid

def stop_node(name, sig=signal.SIGTERM):
    state = load_state()
    if name not in state:
        return
    pid = state[name]
    if is_pid_alive(pid):
        try:
            os.kill(pid, sig)
            print(f"✓ Killed {name} (PID {pid}) with {sig.name}")
        except Exception as e:
            print(f"Error killing {name}: {e}")
    del state[name]
    save_state(state)

def start_all():
    os.makedirs(DATA_DIR, exist_ok=True)
    start_node("coordinator")
    time.sleep(0.5)
    start_node("broker-1")
    start_node("broker-2")
    start_node("broker-3")
    time.sleep(1.0)
    print("\n✓ 3-Broker cluster + Consensus coordinator are active!")

def stop_all():
    state = load_state()
    for name in list(state.keys()):
        stop_node(name, signal.SIGTERM)
    print("✓ All cluster processes stopped.")

def status():
    state = load_state()
    print("=== CLUSTER PROCESS STATUS ===")
    for name, info in NODES.items():
        pid = state.get(name)
        alive = is_pid_alive(pid) if pid else False
        status_str = f"RUNNING (PID {pid})" if alive else "STOPPED"
        print(f"• {name:<12} (Port {info['port']}): {status_str}")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python3 scripts/cluster.py [start|stop|restart|status|kill <node>|start_node <node>]")
        sys.exit(1)

    cmd = sys.argv[1]
    if cmd == "start":
        start_all()
    elif cmd == "stop":
        stop_all()
    elif cmd == "restart":
        stop_all()
        time.sleep(0.5)
        start_all()
    elif cmd == "status":
        status()
    elif cmd == "kill" and len(sys.argv) > 2:
        stop_node(sys.argv[2], signal.SIGKILL)
    elif cmd == "start_node" and len(sys.argv) > 2:
        start_node(sys.argv[2])
    else:
        print("Unknown command:", cmd)
