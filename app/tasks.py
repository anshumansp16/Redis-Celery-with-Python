from celery_config import celery_app, setup_celery_logging
import time
import logging
import os

# Setup task-specific logging
def get_task_logger(task_name, user_id=None):
    """Get a logger for specific task and user"""
    logger_name = f"{task_name}"
    if user_id:
        logger_name += f"_user_{user_id}"

    logger = logging.getLogger(logger_name)

    # Only add handlers if not already added
    if not logger.handlers:
        logger.setLevel(logging.INFO)

        # Create logs directory
        os.makedirs("logs", exist_ok=True)

        # File handler - separate log file per task/user
        log_filename = f"logs/{logger_name}.log"
        file_handler = logging.FileHandler(log_filename)
        file_handler.setLevel(logging.INFO)

        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)

        # Formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - [%(levelname)s] - %(message)s'
        )
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger


@celery_app.task(name='tasks.long_task_queue_1', bind=True)
def long_task_queue_1(self, user_id: str, duration: int = 60):
    """Long running task for queue 1 - logs every 10 seconds"""
    logger = get_task_logger("queue_1_task", user_id)

    logger.info(f"Starting long task for user {user_id} (duration: {duration}s)")
    logger.info(f"Task ID: {self.request.id}")
    logger.info(f"Queue: queue_1")

    # Log every 10 seconds - for 60 second task = 6 updates
    log_interval = 10  # seconds
    total_steps = duration // log_interval

    for i in range(1, total_steps + 1):
        time.sleep(log_interval)
        progress = (i / total_steps) * 100
        logger.info(f"User {user_id} - Progress: {progress:.1f}% ({i}/{total_steps})")

        # Update task state
        self.update_state(
            state='PROGRESS',
            meta={'current': i, 'total': total_steps, 'status': f'Processing step {i}/{total_steps}'}
        )

    logger.info(f"Task completed for user {user_id}")
    return {
        'status': 'completed',
        'user_id': user_id,
        'queue': 'queue_1',
        'duration': duration,
        'task_id': self.request.id
    }


@celery_app.task(name='tasks.long_task_queue_2', bind=True)
def long_task_queue_2(self, user_id: str, duration: int = 60):
    """Long running task for queue 2 - logs every 10 seconds"""
    logger = get_task_logger("queue_2_task", user_id)

    logger.info(f"Starting long task for user {user_id} (duration: {duration}s)")
    logger.info(f"Task ID: {self.request.id}")
    logger.info(f"Queue: queue_2")

    # Log every 10 seconds - for 60 second task = 6 updates
    log_interval = 10  # seconds
    total_steps = duration // log_interval

    for i in range(1, total_steps + 1):
        time.sleep(log_interval)
        progress = (i / total_steps) * 100
        logger.info(f"User {user_id} - Progress: {progress:.1f}% ({i}/{total_steps})")

        self.update_state(
            state='PROGRESS',
            meta={'current': i, 'total': total_steps, 'status': f'Processing step {i}/{total_steps}'}
        )

    logger.info(f"Task completed for user {user_id}")
    return {
        'status': 'completed',
        'user_id': user_id,
        'queue': 'queue_2',
        'duration': duration,
        'task_id': self.request.id
    }


@celery_app.task(name='tasks.long_task_queue_3', bind=True)
def long_task_queue_3(self, user_id: str, duration: int = 60):
    """Long running task for queue 3 - logs every 10 seconds"""
    logger = get_task_logger("queue_3_task", user_id)

    logger.info(f"Starting long task for user {user_id} (duration: {duration}s)")
    logger.info(f"Task ID: {self.request.id}")
    logger.info(f"Queue: queue_3")

    # Log every 10 seconds - for 60 second task = 6 updates
    log_interval = 10  # seconds
    total_steps = duration // log_interval

    for i in range(1, total_steps + 1):
        time.sleep(log_interval)
        progress = (i / total_steps) * 100
        logger.info(f"User {user_id} - Progress: {progress:.1f}% ({i}/{total_steps})")

        self.update_state(
            state='PROGRESS',
            meta={'current': i, 'total': total_steps, 'status': f'Processing step {i}/{total_steps}'}
        )

    logger.info(f"Task completed for user {user_id}")
    return {
        'status': 'completed',
        'user_id': user_id,
        'queue': 'queue_3',
        'duration': duration,
        'task_id': self.request.id
    }


@celery_app.task(name='tasks.long_task_default', bind=True)
def long_task_default(self, user_id: str, duration: int = 60):
    """Long running task for default queue - logs every 10 seconds"""
    logger = get_task_logger("default_task", user_id)

    logger.info(f"Starting long task for user {user_id} (duration: {duration}s)")
    logger.info(f"Task ID: {self.request.id}")
    logger.info(f"Queue: default")

    # Log every 10 seconds - for 60 second task = 6 updates
    log_interval = 10  # seconds
    total_steps = duration // log_interval

    for i in range(1, total_steps + 1):
        time.sleep(log_interval)
        progress = (i / total_steps) * 100
        logger.info(f"User {user_id} - Progress: {progress:.1f}% ({i}/{total_steps})")

        self.update_state(
            state='PROGRESS',
            meta={'current': i, 'total': total_steps, 'status': f'Processing step {i}/{total_steps}'}
        )

    logger.info(f"Task completed for user {user_id}")
    return {
        'status': 'completed',
        'user_id': user_id,
        'queue': 'default',
        'duration': duration,
        'task_id': self.request.id
    }
