from celery import Celery
import logging
import os

# Redis connection
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

# Create Celery app
celery_app = Celery(
    "worker",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=['tasks']  # Explicitly include tasks module
)

# Celery configuration
celery_app.conf.update(
    # Task routing - define multiple queues
    task_routes={
        'tasks.long_task_queue_1': {'queue': 'queue_1'},
        'tasks.long_task_queue_2': {'queue': 'queue_2'},
        'tasks.long_task_queue_3': {'queue': 'queue_3'},
        'tasks.long_task_default': {'queue': 'default'},
    },

    # Task settings
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='UTC',
    enable_utc=True,

    # Task execution settings
    task_track_started=True,
    task_time_limit=30 * 60,  # 30 minutes max
    task_soft_time_limit=25 * 60,  # 25 minutes soft limit

    # Result backend settings
    result_expires=3600,  # Results expire after 1 hour
    result_extended=True,
)

# Configure logging
def setup_celery_logging(worker_name="worker"):
    """Setup separate logging for each worker"""
    logger = logging.getLogger(worker_name)
    logger.setLevel(logging.INFO)

    # Create logs directory if it doesn't exist
    os.makedirs("logs", exist_ok=True)

    # File handler - separate log file per worker
    file_handler = logging.FileHandler(f"logs/{worker_name}.log")
    file_handler.setLevel(logging.INFO)

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)

    # Formatter
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    # Add handlers
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger
