#!/usr/bin/env python3
from worker_base import WorkerBase

if __name__ == '__main__':
    worker = WorkerBase('Worker-2', 'queue2')
    worker.start_consuming()