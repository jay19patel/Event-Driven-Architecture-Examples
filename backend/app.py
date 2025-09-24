from flask import Flask, request, jsonify, render_template
from flask_cors import CORS
import pika
import json
import uuid
import os
import time
from datetime import datetime

app = Flask(__name__)
CORS(app)

# In-memory task storage (in production, use database)
tasks_db = {}

def get_rabbitmq_connection():
    rabbitmq_host = os.getenv('RABBITMQ_HOST', 'localhost')
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=rabbitmq_host)
    )
    return connection

def setup_queues():
    connection = get_rabbitmq_connection()
    channel = connection.channel()

    # Declare 3 queues
    queues = ['queue1', 'queue2', 'queue3']
    for queue in queues:
        channel.queue_declare(queue=queue, durable=True)

    connection.close()

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/send-task', methods=['POST'])
def send_task():
    try:
        data = request.json
        company_name = data.get('company_name')
        task_id = data.get('id', str(uuid.uuid4()))

        if not company_name:
            return jsonify({'error': 'Company name is required'}), 400

        # Create task payload
        task = {
            'id': task_id,
            'company_name': company_name
        }

        # Send to one of the 3 queues (round-robin)
        queue_index = hash(task_id) % 3
        queue_name = f'queue{queue_index + 1}'

        # Store task in memory with initial status
        tasks_db[task_id] = {
            'id': task_id,
            'company_name': company_name,
            'queue': queue_name,
            'status': 'pending',
            'submitted_at': datetime.now().isoformat(),
            'started_at': None,
            'completed_at': None
        }

        connection = get_rabbitmq_connection()
        channel = connection.channel()

        channel.basic_publish(
            exchange='',
            routing_key=queue_name,
            body=json.dumps(task),
            properties=pika.BasicProperties(delivery_mode=2)
        )

        connection.close()

        return jsonify({
            'success': True,
            'message': f'Task sent successfully to {queue_name}',
            'task_id': task_id,
            'company_name': company_name,
            'queue': queue_name
        })

    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/task-status/<task_id>', methods=['GET'])
def get_task_status(task_id):
    if task_id in tasks_db:
        task = tasks_db[task_id].copy()

        # Check if task is stuck (more than 30 seconds without completion)
        if task['status'] == 'pending' or task['status'] == 'processing':
            submitted_time = datetime.fromisoformat(task['submitted_at'])
            time_elapsed = (datetime.now() - submitted_time).total_seconds()

            if time_elapsed > 30:  # 30 seconds timeout
                task['status'] = 'failed'
                task['error'] = 'Worker timeout or unavailable'
                tasks_db[task_id] = task

        return jsonify(task)
    else:
        return jsonify({'error': 'Task not found'}), 404

@app.route('/update-task-status', methods=['POST'])
def update_task_status():
    try:
        data = request.json
        task_id = data.get('id')
        new_status = data.get('status')

        if task_id in tasks_db:
            tasks_db[task_id]['status'] = new_status

            if new_status == 'processing':
                tasks_db[task_id]['started_at'] = datetime.now().isoformat()
            elif new_status == 'completed':
                tasks_db[task_id]['completed_at'] = datetime.now().isoformat()

            return jsonify({'success': True})
        else:
            return jsonify({'error': 'Task not found'}), 404

    except Exception as e:
        return jsonify({'error': str(e)}), 500

if __name__ == '__main__':
    setup_queues()
    app.run(host='0.0.0.0', port=5000, debug=True)