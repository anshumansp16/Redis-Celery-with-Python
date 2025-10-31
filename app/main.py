from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import tasks
from celery.result import AsyncResult
from celery_config import celery_app
import subprocess
import atexit
import signal
import sys

app = FastAPI(title="Celery Test API", version="1.0.0")

# Configuration for workers
NUM_WORKERS = 4  # Number of worker processes (scales to handle many queues)
WORKER_CONCURRENCY = 4  # Tasks each worker can handle simultaneously

# Store worker processes
worker_processes = []

def start_celery_workers():
    """
    Start Celery workers that listen to ALL queues.
    This approach scales to hundreds of queues without spawning hundreds of processes.
    """
    print("\n" + "="*60)
    print("Starting Celery Workers...")
    print(f"Workers: {NUM_WORKERS} | Concurrency per worker: {WORKER_CONCURRENCY}")
    print(f"Total capacity: {NUM_WORKERS * WORKER_CONCURRENCY} simultaneous tasks")
    print("="*60)
    
    for i in range(NUM_WORKERS):
        cmd = [
            "celery",
            "-A", "celery_config.celery_app",
            "worker",
            "--loglevel=info",
            # Listen to ALL queues - scalable approach
            "--queues=default,queue_1,queue_2,queue_3",
            f"--concurrency={WORKER_CONCURRENCY}",
            f"--hostname=worker_{i}@%h"
        ]
        
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        worker_processes.append(process)
        print(f"✓ Started worker_{i} (PID: {process.pid})")
    
    print("="*60)
    print("All workers started and listening to ALL queues!")
    print("Workers will auto-distribute tasks across queues")
    print("="*60 + "\n")

def stop_celery_workers(): 
    """Stop all Celery workers"""
    print("\n" + "="*60)
    print("Stopping Celery Workers...")
    print("="*60)
    
    for process in worker_processes:
        try:
            process.terminate()
            process.wait(timeout=5)
            print(f"✓ Stopped worker (PID: {process.pid})")
        except subprocess.TimeoutExpired:
            process.kill()
            print(f"✓ Force killed worker (PID: {process.pid})")
    
    print("="*60)
    print("All workers stopped!")
    print("="*60 + "\n")

# Register cleanup handlers
atexit.register(stop_celery_workers)

def signal_handler(sig, frame):
    """Handle interrupt signals"""
    print("\n\nReceived interrupt signal, shutting down...")
    stop_celery_workers()
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# Start workers on startup
@app.on_event("startup")
async def startup_event():
    start_celery_workers()


class TaskRequest(BaseModel):
    user_id: str
    duration: int = 60  # Duration in seconds
    queue: str = "default"  # Which queue to use


class BulkTaskRequest(BaseModel):
    user_ids: List[str]
    duration: int = 60
    queue: str = "default"


class TaskResponse(BaseModel):
    task_id: str
    user_id: str
    queue: str
    status: str


@app.get("/")
async def root():
    """Root endpoint"""
    return {
        "message": "Celery Test API",
        "endpoints": {
            "create_task": "/task",
            "bulk_tasks": "/tasks/bulk",
            "task_status": "/task/{task_id}",
            "health": "/health"
        }
    }


@app.get("/health")
async def health():
    """Health check endpoint"""
    try:
        # Check if Redis is accessible
        celery_app.backend.get("test")
        return {"status": "healthy", "redis": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "error": str(e)}


@app.post("/task", response_model=TaskResponse)
async def create_task(request: TaskRequest):
    """
    Create a single task

    - **user_id**: User identifier
    - **duration**: Task duration in seconds (default: 60)
    - **queue**: Queue name (default, queue_1, queue_2, queue_3)
    """
    # Select task based on queue
    task_map = {
        "default": tasks.long_task_default,
        "queue_1": tasks.long_task_queue_1,
        "queue_2": tasks.long_task_queue_2,
        "queue_3": tasks.long_task_queue_3,
    }

    if request.queue not in task_map:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid queue. Choose from: {list(task_map.keys())}"
        )

    # Send task to Celery
    task = task_map[request.queue].apply_async(
        args=[request.user_id, request.duration]
    )

    return TaskResponse(
        task_id=task.id,
        user_id=request.user_id,
        queue=request.queue,
        status="submitted"
    )


@app.post("/tasks/bulk")
async def create_bulk_tasks(request: BulkTaskRequest):
    """
    Create multiple tasks simultaneously for different users

    - **user_ids**: List of user identifiers
    - **duration**: Task duration in seconds for all tasks
    - **queue**: Queue name to use for all tasks
    """
    task_map = {
        "default": tasks.long_task_default,
        "queue_1": tasks.long_task_queue_1,
        "queue_2": tasks.long_task_queue_2,
        "queue_3": tasks.long_task_queue_3,
    }

    if request.queue not in task_map:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid queue. Choose from: {list(task_map.keys())}"
        )

    # Submit all tasks simultaneously
    submitted_tasks = []
    for user_id in request.user_ids:
        task = task_map[request.queue].apply_async(
            args=[user_id, request.duration]
        )
        submitted_tasks.append({
            "task_id": task.id,
            "user_id": user_id,
            "queue": request.queue,
            "status": "submitted"
        })

    return {
        "message": f"Submitted {len(submitted_tasks)} tasks",
        "tasks": submitted_tasks
    }


@app.get("/task/{task_id}")
async def get_task_status(task_id: str):
    """
    Get task status by task ID

    - **task_id**: The task ID returned when creating a task
    """
    task_result = AsyncResult(task_id, app=celery_app)

    if task_result.state == 'PENDING':
        response = {
            'task_id': task_id,
            'state': task_result.state,
            'status': 'Task is waiting to be processed'
        }
    elif task_result.state == 'PROGRESS':
        response = {
            'task_id': task_id,
            'state': task_result.state,
            'status': task_result.info.get('status', ''),
            'current': task_result.info.get('current', 0),
            'total': task_result.info.get('total', 1),
        }
    elif task_result.state == 'SUCCESS':
        response = {
            'task_id': task_id,
            'state': task_result.state,
            'result': task_result.result
        }
    else:
        # Task failed or in unknown state
        response = {
            'task_id': task_id,
            'state': task_result.state,
            'status': str(task_result.info)
        }

    return response


@app.post("/tasks/test-simultaneous")
async def test_simultaneous_tasks():
    """
    Test endpoint: Creates 5 simultaneous tasks for different users across different queues
    Each task runs for 60 seconds (1 minute) with logs every 10 seconds
    """
    users = ["user_1", "user_2", "user_3", "user_4", "user_5"]
    queues = ["queue_1", "queue_2", "queue_3", "default", "queue_1"]
    duration = 60  # 60 seconds (1 minute) with logs every 10 seconds

    task_map = {
        "default": tasks.long_task_default,
        "queue_1": tasks.long_task_queue_1,
        "queue_2": tasks.long_task_queue_2,
        "queue_3": tasks.long_task_queue_3,
    }

    submitted_tasks = []
    for user_id, queue in zip(users, queues):
        task = task_map[queue].apply_async(args=[user_id, duration])
        submitted_tasks.append({
            "task_id": task.id,
            "user_id": user_id,
            "queue": queue,
            "status": "submitted"
        })

    return {
        "message": "Test: 5 simultaneous tasks submitted",
        "tasks": submitted_tasks,
        "note": "Each task runs for 60 seconds with logs every 10 seconds. Check logs/ directory for separate log files per user"
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
