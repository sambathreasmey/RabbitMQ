import os

class Config:
    RABBIT_USER = os.getenv('RABBITMQ_USER', 'guest')
    RABBIT_PASS = os.getenv('RABBITMQ_PASS', 'guest')
    RABBIT_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
    
    # Queue Settings
    QUEUE_NAME = 'telegram_notifications'
    DLX_NAME = 'notifications_dead_letter'
    
    # 7 Day TTL in ms
    MESSAGE_TTL = 604800000 
    
    # Telegram
    BOT_TOKEN = os.getenv('BOT_TOKEN', 'YOUR_TELEGRAM_BOT_TOKEN')