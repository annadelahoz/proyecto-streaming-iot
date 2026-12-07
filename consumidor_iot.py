import json
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient

cliente_mongo = MongoClient('mongodb://localhost:27017/')
db = cliente_mongo['invernadero_db']
coleccion = db['telemetria_enriquecida']

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Esperando mensajes para enriquecer... (Ctrl+C para detener)")
try:
    for mensaje in consumer:
        datos = mensaje.value
        s_id = datos.get("sensor_id")
        meta = sensores_info.get(s_id, {"ubicacion": "Desconocida", "responsable": "Sin asignar"})
        
        documento_final = {
            "sensor_id": s_id,
            "temperatura": datos.get("temperatura"),
            "ubicacion": meta["ubicacion"],
            "responsable": meta["responsable"],
            "timestamp": datetime.now().isoformat()
        }
        
        coleccion.insert_one(documento_final)
        print(f"Guardado en MongoDB: {documento_final}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")