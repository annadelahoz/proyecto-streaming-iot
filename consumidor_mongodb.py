import json
from kafka import KafkaConsumer
from pymongo import MongoClient

cliente_mongo = MongoClient('mongodb://localhost:27017/')
db = cliente_mongo['invernadero_db']
coleccion = db['alertas_temperatura']

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Guardando alertas críticas en MongoDB... (Ctrl+C para detener)")
try:
    for mensaje in consumer:
        datos = mensaje.value
        coleccion.insert_one(datos)
        print(f"[MONGO] Alerta guardada: {datos}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")