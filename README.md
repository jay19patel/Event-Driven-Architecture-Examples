# Event-Driven Task System

A simple event-driven system using RabbitMQ, Flask, and Docker Compose with 3 worker services.

## Features

- Web frontend to submit tasks with company name and ID
- Flask backend that sends tasks to RabbitMQ queues
- 3 worker services that process tasks from different queues
- Each worker simulates 20-second processing time
- Docker Compose setup for easy deployment

## Quick Start

1. **Start the system:**
   ```bash
   docker-compose up --build
   ```

2. **Access the web interface:**
   Open your browser and go to `http://localhost:5000`

3. **Submit a task:**
   - Enter a company name
   - Optionally provide a task ID (auto-generated if empty)
   - Click "Send Task to Queue"

4. **Monitor workers:**
   Check Docker logs to see workers processing tasks:
   ```bash
   docker-compose logs worker1
   docker-compose logs worker2
   docker-compose logs worker3
   ```

## System Architecture

```
Frontend (HTML/JS) → Flask Backend → RabbitMQ → 3 Workers
```

- **Frontend**: Simple HTML form with JavaScript
- **Backend**: Flask app that accepts tasks and sends them to RabbitMQ
- **RabbitMQ**: Message broker with 3 queues (queue1, queue2, queue3)
- **Workers**: 3 Python services that process tasks with 20-second delay

## Services

- **rabbitmq**: RabbitMQ message broker (ports 5672, 15672)
- **backend**: Flask web server (port 5000)
- **worker1**: Processes tasks from queue1
- **worker2**: Processes tasks from queue2
- **worker3**: Processes tasks from queue3

## RabbitMQ Management

Access RabbitMQ management interface at `http://localhost:15672`
- Username: guest
- Password: guest

## Stop the system

```bash
docker-compose down
```