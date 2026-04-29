import pika
import json
from config import Config

class NotificationPublisher:
    def __enter__(self):
        credentials = pika.PlainCredentials(Config.RABBIT_USER, Config.RABBIT_PASS)
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=Config.RABBIT_HOST, credentials=credentials)
        )
        self.channel = self.connection.channel()
        
        # Setup Main Queue with 7-day TTL and Dead Letter logic
        args = {
            'x-message-ttl': Config.MESSAGE_TTL,
            'x-dead-letter-exchange': '',
            'x-dead-letter-routing-key': Config.DLX_NAME
        }
        self.channel.queue_declare(queue=Config.QUEUE_NAME, durable=True, arguments=args)
        self.channel.queue_declare(queue=Config.DLX_NAME, durable=True)
        return self

    def publish(self, user_id, message):
        payload = {"user_id": user_id, "message": message}
        self.channel.basic_publish(
            exchange='',
            routing_key=Config.QUEUE_NAME,
            body=json.dumps(payload),
            properties=pika.BasicProperties(delivery_mode=2)
        )

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.connection.close()

if __name__ == "__main__":
    with NotificationPublisher() as pub:
        pub.publish(762808963, "<b>System Alert:</b> Best practice pipeline active.")