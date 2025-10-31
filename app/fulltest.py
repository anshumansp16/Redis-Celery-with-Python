#!/usr/bin/env python3
"""
Submit campaign and watch logs in the SAME terminal
Usage: python submit_and_watch.py <user_id>
"""

import requests
import time
import sys
import os
from pathlib import Path

BASE_URL = "http://localhost:8000"


def submit_campaign(user_id: str, duration: int = 600):
    """Submit a campaign"""
    print(f"\n{'='*70}")
    print(f"  SUBMITTING CAMPAIGN FOR: {user_id}")
    print(f"{'='*70}\n")
    
    payload = {
        "user_id": user_id,
        "duration": duration,
        "queue": "queue_1"
    }
    
    try:
        response = requests.post(f"{BASE_URL}/task", json=payload, timeout=5)
        result = response.json()
        
        print(f"✓ Campaign submitted successfully!")
        print(f"  User ID: {user_id}")
        print(f"  Task ID: {result['task_id']}")
        print(f"  Duration: {duration} seconds ({duration//60} minutes)")
        print(f"  Queue: {result['queue']}")
        
        return result['task_id']
    
    except requests.exceptions.ConnectionError:
        print("✗ Cannot connect to API. Is the server running?")
        print("  Start it with: cd app && python main.py")
        sys.exit(1)
    except Exception as e:
        print(f"✗ Error: {e}")
        sys.exit(1)


def watch_logs(user_id: str, task_id: str):
    """Watch logs for this user in real-time"""
    log_file = Path(f"logs/queue_1_task_user_{user_id}.log")
    
    print(f"\n{'='*70}")
    print(f"  WATCHING LOGS FOR: {user_id}")
    print(f"{'='*70}")
    print(f"Task ID: {task_id}")
    print(f"Log file: {log_file}")
    print(f"\nWaiting for task to start...")
    print(f"Press Ctrl+C to stop watching\n")
    print(f"{'-'*70}\n")
    
    # Wait for log file to be created
    timeout = 10
    start = time.time()
    while not log_file.exists():
        if time.time() - start > timeout:
            print("✗ Log file not created. Task may have failed.")
            sys.exit(1)
        time.sleep(0.5)
    
    # Track position in file
    position = 0
    
    try:
        while True:
            if log_file.exists():
                current_size = log_file.stat().st_size
                
                if current_size > position:
                    with open(log_file, 'r') as f:
                        f.seek(position)
                        new_lines = f.read()
                        if new_lines:
                            print(new_lines, end='')
                        position = current_size
            
            time.sleep(1)
    
    except KeyboardInterrupt:
        print(f"\n\n{'='*70}")
        print(f"  STOPPED WATCHING LOGS")
        print(f"{'='*70}")
        print(f"\nYou can resume watching with:")
        print(f"  tail -f {log_file}\n")


def main():
    if len(sys.argv) < 2:
        print("Usage: python submit_and_watch.py <user_id> [duration_in_seconds]")
        print("\nExamples:")
        print("  python submit_and_watch.py john")
        print("  python submit_and_watch.py alice 300")
        print("  python submit_and_watch.py user_1 600")
        sys.exit(1)
    
    user_id = sys.argv[1]
    duration = int(sys.argv[2]) if len(sys.argv) > 2 else 600
    
    # Submit campaign
    task_id = submit_campaign(user_id, duration)
    
    # Watch logs
    watch_logs(user_id, task_id)


if __name__ == "__main__":
    main()

