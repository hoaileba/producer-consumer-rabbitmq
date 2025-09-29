#!/usr/bin/env python3
import argparse
import json
import time
import os
from datetime import datetime
from dotenv import load_dotenv
import pika

load_dotenv()

class MessageConsumer:    
    def __init__(
        self, 
        queue_name: str, 
        worker_id: int = 1,
        connection: pika.BlockingConnection = None,
        sleep_time: int = 1
    ):
        self.queue_name = queue_name
        self.worker_id = worker_id
        self.running = True
        self.message_count = 0
        self.connection = connection
        self.sleep_time = sleep_time


    def process_message(self, ch, method, properties, body):
        """Process received message"""
        try:
            # Parse message
            payload = json.loads(body)
            message = payload.get('message', 'Unknown message')
            timestamp = payload.get('timestamp', 'Unknown timestamp')
            producer_worker = payload.get('producer_id', 'Unknown')
            message_id = payload.get('message_id', 'Unknown')
            
            # Process message (simulate work with 1 second sleep)
            print(f"[INFO] Worker {self.worker_id}: Received message #{message_id} from producer worker {producer_worker}")
            print(f"   Message: {message}")
            print(f"   Timestamp: {timestamp}")
            
            time.sleep(self.sleep_time) 
            
            # Acknowledge message
            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.message_count += 1
            
            # print(f"Worker {self.worker_id}: Processed message #{message_id} (Total processed: {self.message_count})")
            print("-" * 50)
            
        except json.JSONDecodeError as e:
            print(f"[ERROR] Worker {self.worker_id}: Invalid JSON in message: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        except Exception as e:
            print(f"[ERROR] Worker {self.worker_id}: Error processing message: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    
    def start(self):
        """Start consuming messages"""
        print(f"Starting consumer worker {self.worker_id} for queue '{self.queue_name}'")
        try:
            channel = self.connection.channel()
            channel.queue_declare(self.queue_name)
            print(f"[INFO] Worker {self.worker_id}: Waiting for messages on '{self.queue_name}'. To exit press CTRL+C")

            # Set up consumer
            def callback(ch, method, properties, body):
                if self.running:
                    self.process_message(ch, method, properties, body)
                else:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            
            # Set QoS to process one message at a time
            channel.basic_qos(prefetch_count=1)
            
            # Start consuming
            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=callback
            )

            channel.start_consuming()
                
        except Exception as e:
            print(f"[ERROR] Worker {self.worker_id}: Failed to start consumer: {e}")
    
    def stop(self):
        """Stop the consumer"""
        print(f"[INFO] Stopping consumer worker {self.worker_id}...")
        self.running = False

def main():
    parser = argparse.ArgumentParser(description='RabbitMQ Message Consumer')
    parser.add_argument('--queue', '-q', default='demo_queue', 
                       help='Queue name to consume messages from (default: demo_queue)')
    parser.add_argument('--worker-id', '-w', type=int, default=1, 
                       help='Worker ID (default: 1)')
    parser.add_argument('--sleep-time', '-s', type=int, default=1, 
                       help='Sleep time in seconds (default: 1)')
    args = parser.parse_args()
    
    print(f"Starting consumer worker {args.worker_id} for queue '{args.queue}'")
    print("-" * 60)
    print(f"Setup connection to RabbitMQ")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv('RABBITMQ_HOST'),
            port=os.getenv('RABBITMQ_PORT'),
            credentials=pika.PlainCredentials(
                os.getenv('RABBITMQ_USERNAME'), 
                os.getenv('RABBITMQ_PASSWORD')          
            )
        )
    )
    print(f"Connection created")
    # Create consumer instance
    consumer = MessageConsumer(args.queue, args.worker_id, connection, args.sleep_time)
    
    try:
        consumer.start()
    except KeyboardInterrupt:
        consumer.stop()
        print("Consumer worker stopped!")


if __name__ == "__main__":
    main()
