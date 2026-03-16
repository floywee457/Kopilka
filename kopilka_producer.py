import requests
import json

from datetime import datetime

import time
from kafka import KafkaProducer

producer=KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


url = 'https://www.cbr-xml-daily.ru/daily_json.js'

response = requests.get(url)
if response.status_code!=200:
    exit(1)

info_values=[]
data=response.json()
rates_date = datetime.strptime(data['Date'], '%Y-%m-%dT%H:%M:%S%z').date()
print(data)
for currency_code,currency_info in data['Valute'].items():


    message={
        'code': currency_code,
        'cours': currency_info['Value'],
        'name': currency_info['Name'],
        'date': str(rates_date)
    }
    producer.send(
        topic='cb_courses',
        value=message

    )
    print(f"Код, отправленный в Kafka:{currency_code}")
    time.sleep(0.2)

producer.flush()




    #Сохранение датасета
# df=pd.DataFrame(info_values)
# df.to_csv('info_o_values.csv',index=False,encoding='utf-8')
# print(df.head())
# print(len(df))



