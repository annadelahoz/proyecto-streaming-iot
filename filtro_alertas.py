import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Filtrando temperaturas > 30°C... (Ctrl+C para detener)")
try:
    for mensaje in consumer:
        datos = mensaje.value
        temp = datos.get("temperatura", 0)
        
        if temp > 30:
            producer.send('alertas-criticas', value=datos)
            producer.flush()
            print(f"[ALERTA ENVIADA] {datos}")
        else:
            print(f"[DESCARTADO] Temp normal ({temp}°C)")
except KeyboardInterrupt:
    print("\nFiltro detenido.")
finally:
    producer.close()