import pika
import json
import requests
import time
from config import Config

def send_telegram(chat_id, text):
    url = f"https://api.telegram.org/bot{Config.BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"}, timeout=5)
        if resp.status_code == 429:
            return "WAIT", resp.json().get('parameters', {}).get('retry_after', 30)
        return resp.status_code == 200, None
    except Exception:
        return "WAIT", 10

def on_message(ch, method, properties, body):
    data = json.loads(body)
    success, wait_time = send_telegram(data['user_id'], data['message'])

    if success is True:
        ch.basic_ack(delivery_tag=method.delivery_tag)
    elif success == "WAIT":
        print(f"⚠️ Rate limit hit. Backing off for {wait_time}s...")
        # IMPORTANT: Nack and Requeue so it stays in RabbitMQ
        time.sleep(2) # Short local sleep to prevent infinite rapid loops
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
    else:
        # Business logic error (e.g. user blocked bot)
        # We REJECT without requeueing. This moves it to the Dead Letter Queue.
        print(f"❌ Permanent failure for {data['user_id']}. Moving to DLQ.")
        ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)

def run_worker():
    credentials = pika.PlainCredentials(Config.RABBIT_USER, Config.RABBIT_PASS)
    conn = pika.BlockingConnection(pika.ConnectionParameters(Config.RABBIT_HOST, credentials=credentials))
    ch = conn.channel()

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=Config.QUEUE_NAME, on_message_callback=on_message)
    
    print("🔥 Worker is ready and resilient. Press Ctrl+C to stop.")
    ch.start_consuming()

if __name__ == "__main__":
    run_worker()