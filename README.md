# Kafka CSV Producer Lab

Цей проєкт піднімає Kafka-кластер у Docker та запускає Python-продюсер, який:
- читає записи з CSV;
- формує JSON-подію для кожного запису;
- публікує кожну подію одночасно у `Topic1` та `Topic2`.

## Склад кластера
- Zookeeper
- Broker1
- Broker2
- Kafka UI

> Schema Registry не додавався, бо серіалізація реалізована через JSON (не Avro).

## Файли
- `producer.py` - Python продюсер.
- `docker-compose.yml` - Kafka кластер, ініціалізація топіків, producer.
- `Dockerfile` - контейнер продюсера.
- `requirements.txt` - залежності Python.

## Запуск
1. Переконайтесь, що Docker Desktop запущений.
2. В корені проєкту виконайте:

```bash
docker compose up --build
```

3. Перейдіть у Kafka UI: [http://localhost:8080](http://localhost:8080)
4. Відкрийте топіки `Topic1` і `Topic2`, перевірте, що в них є повідомлення.

## Керування кількістю повідомлень
За замовчуванням відправляється `300` записів CSV (кожен запис у два топіки).

Змініть у `docker-compose.yml` для сервісу `producer`:
- `MAX_MESSAGES` - скільки CSV-записів відправити (`0` = весь файл);
- `SEND_DELAY_SECONDS` - затримка між записами.

## Перевірка топіків через CLI (опційно)
```bash
docker exec -it broker1 kafka-topics --list --bootstrap-server broker1:9092
```

## Git (локальний репозиторій)
```bash
git init
git add .
git commit -m "Add Dockerized Kafka cluster and Python CSV producer"
```

Для `push` додайте remote:
```bash
git remote add origin <YOUR_REMOTE_URL>
git branch -M main
git push -u origin main
```
