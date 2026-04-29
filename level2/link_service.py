import pika
import json

if __name__ == "__main__":
    # 1. Setup connection ONCE
    credentials = pika.PlainCredentials('guest', 'guest')
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost', credentials=credentials))
    channel = connection.channel()
    channel.queue_declare(queue='telegram_notifications', durable=True)

    MY_USER_ID = 762808963 
    
    print(f"🚀 Blasting 1,000 tasks to RabbitMQ...")
    
    # 2. Run the loop inside the open connection
    for i in range(5):
        payload = {
            "user_id": MY_USER_ID, 
            "message": f"<b>Test #{i+1}</b>\nYour RabbitMQ pipeline is working."
        }
        
        channel.basic_publish(
            exchange='',
            routing_key='telegram_notifications',
            body=json.dumps(payload),
            properties=pika.BasicProperties(delivery_mode=2) 
        )

    # 3. Close when finished
    connection.close()
    print("✅ All 1,000 tasks are now sitting in the queue!")