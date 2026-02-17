import config
from message import Message, MessageDeserializer
from confluent_kafka import DeserializingConsumer

deserializer = MessageDeserializer()
conf = {
    'bootstrap.servers': config.BOOTSTRAP,  # Брокер куда стучимся
    'group.id': 'group-1',  # Группа текущего консьюмера
    'auto.offset.reset': 'earliest',  # Если нет сохранённых офсетов начинаем читать с начала
    'enable.auto.commit': True,  # Автоматически коммитим офсеты после чтения
    'value.deserializer': deserializer,  # callable которые отвечает за десериализацию значения
}

consumer = DeserializingConsumer(conf)
consumer.subscribe([config.TOPIC])

try:
    while True:
        msg = consumer.poll(0.1)

        if msg is None:
            continue
        if msg.error():
            print(f'Ошибка: {msg.error()}')
            continue

        key = msg.key().decode('utf-8')
        value = msg.value()  # type: Message
        print(f'Получено сообщение: {key=}, {value.receiver}, {value.text} offset={msg.offset()}')
finally:
    consumer.close()
