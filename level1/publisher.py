import pika
import json
import time

def send_notification_task(user_id, message_text):
    # 1. Connect to RabbitMQ (assuming it's running locally on default port)
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()

    # 2. Ensure the queue exists (creates it if it doesn't)
    queue_name = 'telegram_notifications'
    channel.queue_declare(queue=queue_name, durable=True)

    # 3. Create the payload
    payload = {
        "user_id": user_id,
        "message": message_text
    }

    # 4. Publish the message to the queue
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(payload),
        properties=pika.BasicProperties(
            delivery_mode=2,  # Make message persistent so it survives broker restarts
        )
    )
    
    print(f"[x] Sent notification task for User {user_id}")
    connection.close()

# Simulate a user linking their account
if __name__ == "__main__":
    while(True):
        time.sleep(0.5)
        send_notification_task(user_id=123456789, message_text="Welcome! Your account is now linked.")