import pika
import json
import time
import os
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

    def update_task_status(self, task_id, status):
        try:
            response = requests.post(f'{self.backend_url}/update-task-status',
                                   json={'id': task_id, 'status': status},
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
            # Parse the task
            task = json.loads(body)
            company_name = task.get('company_name')
            task_id = task.get('id')

            print(f"[{self.worker_name}] Processing task: ID={task_id}, Company={company_name}")

            # Update status to processing
            self.update_task_status(task_id, 'processing')

            # Simulate processing with 20 second sleep
            print(f"[{self.worker_name}] Starting 20-second processing...")
            time.sleep(20)

            # Update status to completed
            self.update_task_status(task_id, 'completed')

            # Create response
            response = f"Task completed by {self.worker_name}: Company '{company_name}' with ID '{task_id}' processed successfully"
            print(f"[{self.worker_name}] {response}")

            # Acknowledge the message
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print(f"[{self.worker_name}] Task acknowledged")

        except Exception as e:
            print(f"[{self.worker_name}] Error processing task: {str(e)}")
            if task_id:
                self.update_task_status(task_id, 'failed')
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    def start_consuming(self):
        print(f"[{self.worker_name}] Starting worker for queue: {self.queue_name}")

        connection = self.get_connection()
        channel = connection.channel()

        # Declare queue to ensure it exists
        channel.queue_declare(queue=self.queue_name, durable=True)

        # Set QoS to process one message at a time
        channel.basic_qos(prefetch_count=1)

        # Set up consumer
        channel.basic_consume(
            queue=self.queue_name,
            on_message_callback=self.process_task
        )

        print(f"[{self.worker_name}] Waiting for messages. To exit press CTRL+C")

        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            print(f"[{self.worker_name}] Stopping...")
            channel.stop_consuming()
            connection.close()