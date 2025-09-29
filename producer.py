import argparse
import pika
import json
import os
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()


class MessageProducer:
    """Producer class to send messages to RabbitMQ queue"""
    
    def __init__(self, queue_name: str, producer_id: int = 1, connection: pika.BlockingConnection = None):
        self.queue_name = queue_name
        self.message_count = 0
        self.connection = connection 
        self.producer_id = producer_id
    
    def send_message(self, message: str, worker_id: int) -> bool:
        """Send a single message to the queue"""
        try:
            channel = self.connection.channel()
            channel.queue_declare(self.queue_name)

            # Create message payload
            payload = {
                'message': message,
                'timestamp': datetime.now().isoformat(),
                'producer_id': self.producer_id,
                'message_id': self.message_count + 1
            }
            
            # Publish message
            channel.basic_publish(
                exchange='',
                routing_key=self.queue_name,
                body=json.dumps(payload),
                properties=pika.BasicProperties(delivery_mode=2)  # Make message persistent
            )
            
            self.message_count += 1
            print(f"[INFO] Worker {worker_id}: Sent message #{self.message_count} to '{self.queue_name}': {message}")
            return True
                
        except Exception as e:
            print(f"[ERROR] Worker {worker_id}: Failed to send message: {e}")
            return False

def main():
    parser = argparse.ArgumentParser(description='RabbitMQ Message Producer')
    parser.add_argument('--queue', '-q', default='demo_queue', 
                       help='Queue name to send messages to (default: demo_queue)')
    parser.add_argument('--producer-id', '-p', type=int, default=1, 
                       help='Producer ID (default: 1)')
    parser.add_argument('--message', '-m', type=str, default="Hello RabbitMQ", 
                       help='Message to send (default: Hello RabbitMQ)')
    
    
    args = parser.parse_args()
    
    print(f"Starting producer for queue '{args.queue}'")
    print("-" * 60)
    
    # Create producer instance
    print(f"Setup connection to RabbitMQ")
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv('RABBITMQ_HOST'),
            port=os.getenv('RABBITMQ_PORT'),
            credentials=pika.PlainCredentials(os.getenv('RABBITMQ_USERNAME'), os.getenv('RABBITMQ_PASSWORD'))
        )
    )
    print(f"Connection created")
    # print(f"Create producer instance")
    producer = MessageProducer(args.queue, args.producer_id, connection=connection)
    producer.send_message(args.message, 1)

    print("-" * 60)
    print(f"producer completed!")


if __name__ == "__main__":
    main()
