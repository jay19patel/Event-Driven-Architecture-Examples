from flask import Flask, request, jsonify, render_template
from flask_cors import CORS
import pika
import json
import uuid
import os

app = Flask(__name__)
CORS(app)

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

if __name__ == '__main__':
    setup_queues()
    app.run(host='0.0.0.0', port=5000, debug=True)