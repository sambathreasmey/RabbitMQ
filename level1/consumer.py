import pika
import json
import time

def send_to_telegram_api(user_id, text):
    # Simulate network delay and Telegram API call
    print(f"    -> [API Call] Sending '{text}' to Telegram user {user_id}...")
    time.sleep(1) 
    # Assume it succeeds for this example
    return True 

def process_notification(ch, method, properties, body):
    # 1. Parse the incoming message
    payload = json.loads(body)
    user_id = payload.get("user_id")
    message = payload.get("message")
    
    print(f"\n[v] Received task for User {user_id}")
    
    # 2. Attempt to send the notification
    success = send_to_telegram_api(user_id, message)
    
    if success:
        print(f"    -> [Success] Message sent.")
        # 3. Acknowledge the message so RabbitMQ deletes it from the queue
        ch.basic_ack(delivery_tag=method.delivery_tag)
    else:
        print(f"    -> [Failed] Telegram API error.")
        # If it failed, you could NACK it to send it back to the queue or a Dead Letter Queue
        # ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

def start_worker():
    # Connect to RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()

    queue_name = 'telegram_notifications'
    channel.queue_declare(queue=queue_name, durable=True)

    # QoS Prefetch: Tell RabbitMQ not to give more than 1 message to a worker at a time.
    # This prevents your worker from pulling 500 messages at once and hitting Telegram rate limits.
    channel.basic_qos(prefetch_count=1)

    # Listen to the queue
    channel.basic_consume(
        queue=queue_name, 
        on_message_callback=process_notification
    )

    print(' [*] Waiting for notification tasks. To exit press CTRL+C')
    channel.start_consuming()

if __name__ == "__main__":
    start_worker()