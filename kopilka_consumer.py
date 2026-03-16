import json
import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
connect = psycopg2.connect(
        database='CB',
        host='localhost',
        port='5432',
        user='postgres',
        password='12345'
    )
cursor = connect.cursor()
try:

    consumer=KafkaConsumer(
        'cb_courses',
        bootstrap_servers = ['localhost:9092'],
        auto_offset_reset = 'earliest',  # читать с самого начала, если не было сохраненных смещений
        enable_auto_commit = True,  # автоматически подтверждать прочитанные сообщения
        group_id = 'hh_consumer_group_1',  # идентификатор группы потребителей
        value_deserializer = lambda m: json.loads(m.decode('utf-8')),  # из байтов в JSON
        key_deserializer = lambda m: m.decode('utf-8') if m else None
    )
    print("Consumer подключился")
except NoBrokersAvailable:
    print("Кафка не запущена")
    exit(1)

print("Начинается чтение из кафки:")
try:
    for message in consumer:
        data=message.value
        currency_code = data.get('code')
        rate_value = data.get('cours')
        currency_name = data.get('name')
        rate_date = data.get('date')

        print(f"📦 Получено: {currency_code} - {rate_value} - {currency_name} - {rate_date}")

        try:
            cursor.execute('''
                 INSERT INTO courses (code, cours, name, date)
                 VALUES (%s, %s, %s, %s)
                 ON CONFLICT (code, date) DO NOTHING
             ''', (currency_code, rate_value, currency_name, rate_date))
            connect.commit()
            print(f"✅ Сохранено: {currency_code}")
        except psycopg2.errors.UniqueViolation:
            print(f"⚠️ Уже есть в БД: {currency_code} на дату {rate_date}")
            connect.rollback()
        except Exception as e:
            print(f"❌ Ошибка при сохранении в БД: {e}")
            connect.rollback()
except KeyboardInterrupt:
    print(f"Остановка консьюмера")
finally:
    consumer.close()
    cursor.close()
    connect.close()
    print("Соединения закрыты")