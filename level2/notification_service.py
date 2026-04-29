import pika
import json
import requests
import time

# --- CONFIGURATION ---
BOT_TOKEN = "YOUR_TELEGRAM_BOT_TOKEN"
API_URL = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

def send_telegram_message(chat_id, text):
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML"
    }
    try:
        response = requests.post(API_URL, json=payload)
        res_data = response.json()

        if response.status_code == 200:
            print(f"✅ Message sent to {chat_id}")
            return True
        elif response.status_code == 429:
            # REALITY: Telegram rate limit hit
            retry_after = res_data.get("parameters", {}).get("retry_after", 30)
            print(f"⚠️ Rate limited! Need to wait {retry_after} seconds.")
            return "RETRY" 
        else:
            print(f"❌ Failed: {res_data.get('description')}")
            return False
    except Exception as e:
        print(f"💥 Connection Error: {e}")
        return "RETRY"

def callback(ch, method, properties, body):
    data = json.loads(body)
    chat_id = data.get("user_id")
    message = data.get("message")

    result = send_telegram_message(chat_id, message)

    if result is True:
        ch.basic_ack(delivery_tag=method.delivery_tag)
    elif result == "RETRY":
        # Requeue the message to try again later
        print("🔄 Requeuing message...")
        time.sleep(5) # Basic wait before putting it back
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    else:
        # Permanent failure (e.g., user blocked bot), remove from queue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# RabbitMQ Setup
credentials = pika.PlainCredentials('guest', 'guest')
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost', credentials=credentials))
channel = connection.channel()

channel.queue_declare(queue='telegram_notifications', durable=True)
channel.basic_qos(prefetch_count=1) # Process one by one
channel.basic_consume(queue='telegram_notifications', on_message_callback=callback)

print("🚀 Notification Service is LIVE. Waiting for tasks...")
channel.start_consuming()