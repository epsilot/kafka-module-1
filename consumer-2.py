import config
from message import Message, MessageDeserializer
from confluent_kafka import Consumer

conf = {
    'bootstrap.servers': config.BOOTSTRAP,  # Брокер куда стучимся
    'group.id': 'group-2',  # Группа текущего консьюмера
    'auto.offset.reset': 'earliest',  # Если нет сохранённых офсетов начинаем читать с начала
    'enable.auto.commit': False,  # Сами управляем коммитом офсетов
    'fetch.wait.max.ms': 50,   # Сколько мс ждать максимум чтобы накопился требуемый батч с сообщениями
    'fetch.min.bytes': 300,   # Сколько хотим минимально видить байт в батче в пределах таймаута
}

consumer = Consumer(conf)
consumer.subscribe([config.TOPIC])

deserializer = MessageDeserializer()
try:
    while True:
        messages = consumer.consume(10, 0.1)

        if not messages:
            continue

        print(f'Прочитана пачка сообщений: {len(messages)}')
        for msg in messages:
            if msg.error():
                print(f'Ошибка: {msg.error()}')
                continue

            key = msg.key().decode('utf-8')
            value = deserializer(msg.value())  # type: Message
            print(f'Получено сообщение: {key=}, {value.receiver}, {value.text} offset={msg.offset()}')

        consumer.commit(asynchronous=False)
finally:
    consumer.close()
