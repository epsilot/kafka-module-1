Apache Kafka для разработки и архитектуры

# Модуль 1. Базовая эксплуатация Apache Kafka

1. Установка требуемых python зависимостей
```shell
    pip install -r requirements.txt
```

2. Разворачивание кластера Kafka
```shell
    sudo docker compose up
```
3. Создание топика
```shell
  sudo docker compose exec -it kafka-0 kafka-topics.sh --create --topic module-1-topic --partitions 3 --replication-factor 2 --bootstrap-server localhost:9092
```

4. Запуск продюсера
```shell
    python -u produce.py
```

5. Запуск консьюмера, который читает по одному сообщению
```shell
    python -u consumer-1.py
```

6. Проверка результатов работы. CURRENT-OFFSET должен быть равен LOG-END-OFFSET
```shell
  sudo docker compose exec -it kafka-0 kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group group-1 --describe
```

7. Запуск консьюмера, который читает сообщения пачкой. В выводе должно быть отражён размер считанной пачки
```shell
    python -u consumer-2.py
```

8Проверка результатов работы. CURRENT-OFFSET должен быть равен LOG-END-OFFSET
```shell
  sudo docker compose exec -it kafka-0 kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group group-2 --describe
```