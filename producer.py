import random
import string
import config

from confluent_kafka import Producer
from message import Message, MessageSerializer

conf = {
    'bootstrap.servers': config.BOOTSTRAP,  # Брокер куда стучимся
    'acks': 'all',  # Требуем подтверждения о всех реплик
    'retries': 3,  # Количество повторных попыток в случае проблем
}

producer = Producer(conf)

messages = 20
chars = string.ascii_uppercase + string.digits

serializer = MessageSerializer()
while messages:
    receiver = f'receiver-{random.randint(1, 10)}'
    text = ''.join(random.choice(chars) for _ in range(random.randint(5, 20)))

    print(f'Message: {text} for {receiver}')

    producer.produce(topic=config.TOPIC, key=receiver, value=serializer(Message(receiver, text)))

    messages -= 1

producer.flush()
