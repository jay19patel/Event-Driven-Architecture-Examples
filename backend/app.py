from flask import Flask, request, jsonify, render_template
from flask_cors import CORS
import pika
import json
import uuid
import os
import time
from datetime import datetime
import threading
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

app = Flask(__name__)
CORS(app)

# In-memory task storage and monitoring
tasks_db = {}
task_analytics = []
email_sent_tasks = set()  # Track which tasks already sent email

def get_rabbitmq_connection():
    rabbitmq_host = os.getenv('RABBITMQ_HOST', 'localhost')
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=rabbitmq_host)
    )
    return connection

def setup_queues():
    connection = get_rabbitmq_connection()
    channel = connection.channel()

    # Simple queue setup - no TTL or complex features
    queues = ['queue1', 'queue2', 'queue3']
    for queue in queues:
        channel.queue_declare(queue=queue, durable=True)

    connection.close()
    print("Queues set up successfully")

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

        # Create simple task
        task = {
            'id': task_id,
            'company_name': company_name
        }

        # Send to random queue (hash-based)
        queue_index = hash(task_id) % 3
        queue_name = f'queue{queue_index + 1}'

        # Store task in memory with tracking
        tasks_db[task_id] = {
            'id': task_id,
            'company_name': company_name,
            'queue': queue_name,
            'status': 'pending',
            'submitted_at': datetime.now().isoformat(),
            'started_at': None,
            'completed_at': None,
            'result': None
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
        return jsonify(task)
    else:
        return jsonify({'error': 'Task not found'}), 404

@app.route('/update-task-status', methods=['POST'])
def update_task_status():
    try:
        data = request.json
        task_id = data.get('id')
        new_status = data.get('status')
        result = data.get('result')

        if task_id in tasks_db:
            tasks_db[task_id]['status'] = new_status

            if new_status == 'processing':
                tasks_db[task_id]['started_at'] = datetime.now().isoformat()
            elif new_status == 'completed':
                tasks_db[task_id]['completed_at'] = datetime.now().isoformat()
                if result:
                    tasks_db[task_id]['result'] = result

            return jsonify({'success': True})
        else:
            return jsonify({'error': 'Task not found'}), 404

    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/analytics')
def get_analytics():
    return jsonify(task_analytics)

@app.route('/analytics-page')
def analytics_page():
    return '''
    <h1>Task Analytics</h1>
    <div id="analytics"></div>
    <script>
        fetch('/analytics')
        .then(r => r.json())
        .then(data => {
            document.getElementById('analytics').innerHTML =
                '<pre>' + JSON.stringify(data, null, 2) + '</pre>';
        });
    </script>
    <style>
        body { font-family: monospace; padding: 20px; }
        pre { background: #f5f5f5; padding: 20px; border-radius: 5px; }
    </style>
    '''

def monitor_tasks():
    """Background task monitoring for timeouts and worker availability"""
    while True:
        try:
            current_time = datetime.now()

            for task_id, task in tasks_db.items():
                if task['status'] in ['pending', 'processing']:
                    submitted_time = datetime.fromisoformat(task['submitted_at'])
                    elapsed_seconds = (current_time - submitted_time).total_seconds()

                    # Check for timeout (60+ seconds)
                    if elapsed_seconds > 60:
                        task['status'] = 'cancelled'
                        task['completed_at'] = current_time.isoformat()

                        # Add to analytics
                        analytics_entry = {
                            'task_id': task_id,
                            'company_name': task['company_name'],
                            'queue': task['queue'],
                            'issue': 'Process timeout - took more than 60 seconds',
                            'elapsed_time': f"{int(elapsed_seconds)} seconds",
                            'detected_at': current_time.isoformat(),
                            'status': 'cancelled'
                        }
                        task_analytics.append(analytics_entry)

                    # Check for worker not available (10+ seconds still pending)
                    elif task['status'] == 'pending' and elapsed_seconds > 10:
                        task['status'] = 'cancelled'
                        task['completed_at'] = current_time.isoformat()

                        # Add to analytics
                        analytics_entry = {
                            'task_id': task_id,
                            'company_name': task['company_name'],
                            'queue': task['queue'],
                            'issue': 'Worker not available - no worker picked up task in 10 seconds',
                            'elapsed_time': f"{int(elapsed_seconds)} seconds",
                            'detected_at': current_time.isoformat(),
                            'status': 'cancelled'
                        }
                        task_analytics.append(analytics_entry)

        except Exception as e:
            print(f"Monitor error: {e}")

        time.sleep(5)  # Check every 5 seconds

def start_monitoring():
    """Start background monitoring thread"""
    monitor_thread = threading.Thread(target=monitor_tasks, daemon=True)
    monitor_thread.start()

if __name__ == '__main__':
    setup_queues()
    start_monitoring()
    app.run(host='0.0.0.0', port=5000, debug=True)