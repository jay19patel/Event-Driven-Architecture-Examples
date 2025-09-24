import pika
import json
import time
import os
import random
import requests

class WorkerBase:
    def __init__(self, worker_name, queue_name):
        self.worker_name = worker_name
        self.queue_name = queue_name
        self.rabbitmq_host = os.getenv('RABBITMQ_HOST', 'localhost')
        self.backend_url = 'http://flask-backend:5000'

    def get_connection(self):
        return pika.BlockingConnection(
            pika.ConnectionParameters(host=self.rabbitmq_host)
        )

    def process_simple_task(self, data):
        """Simple processing: convert ID to hash, then to square"""
        task_id = data.get('id', '1')
        company_name = data.get('company_name', 'Unknown')

        # Convert ID to numeric hash and get square
        id_hash = abs(hash(task_id)) % 10000
        result = id_hash ** 2

        # Random processing time between 10-30 seconds
        process_time = random.randint(10, 30)

        print(f"[{self.worker_name}] Processing task {task_id} ({company_name}) for {process_time} seconds...")
        time.sleep(process_time)

        response = {
            'task_id': task_id,
            'company_name': company_name,
            'result': result,
            'processed_by': self.worker_name
        }

        print(f"[{self.worker_name}] Task {task_id} ({company_name}) completed. Result: {result}")
        return response

    def update_task_status(self, task_id, status, result=None):
        """Update task status in backend"""
        try:
            payload = {'id': task_id, 'status': status}
            if result:
                payload['result'] = result

            response = requests.post(f'{self.backend_url}/update-task-status',
                                   json=payload,
                                   timeout=5)
            if response.status_code == 200:
                print(f"[{self.worker_name}] Updated task {task_id} status to {status}")
            else:
                print(f"[{self.worker_name}] Failed to update task status: {response.text}")
        except Exception as e:
            print(f"[{self.worker_name}] Error updating task status: {str(e)}")

    def process_task(self, ch, method, properties, body):
        task_id = None
        try:
            # Parse task
            task = json.loads(body)
            task_id = task.get('id')
            print(f"[{self.worker_name}] Received task: {task}")

            # Update status to processing
            self.update_task_status(task_id, 'processing')

            # Process task
            result = self.process_simple_task(task)

            # Update status to completed with result
            self.update_task_status(task_id, 'completed', result)

            # Send result back (for logs)
            print(f"[{self.worker_name}] RESULT: {json.dumps(result)}")

            # Acknowledge message
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print(f"[{self.worker_name}] Task acknowledged and completed")

        except Exception as e:
            print(f"[{self.worker_name}] ERROR: {str(e)}")
            if task_id:
                self.update_task_status(task_id, 'cancelled')
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    def start_consuming(self):
        print(f"[{self.worker_name}] Starting worker for queue: {self.queue_name}")

        connection = self.get_connection()
        channel = connection.channel()

        # Declare queue
        channel.queue_declare(queue=self.queue_name, durable=True)
        channel.basic_qos(prefetch_count=1)

        # Set up consumer
        channel.basic_consume(
            queue=self.queue_name,
            on_message_callback=self.process_task
        )

        print(f"[{self.worker_name}] Waiting for messages...")

        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            print(f"[{self.worker_name}] Stopping...")
            channel.stop_consuming()
            connection.close()