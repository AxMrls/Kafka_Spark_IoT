# Kafka y PySpark · Actividad 3

Ambos scripts leen el mismo topic de Kafka. `spark_conteo.py` muestra el conteo acumulado por sensor en modo complete. `spark_ventana.py` imprime en modo update los promedios que cambiaron en el último microbatch. Agrupa por sensor y por ventanas de 30 s que avanzan 10 s y aplica un watermark de 30 s.

## Ejecutar

Usa Java 17, Python 3.11 y PySpark 3.5.0. Arranca un broker Kafka y crea un topic antes de ejecutar los scripts. De forma predeterminada usan `localhost:9092` y el topic `sensores`. Define `KAFKA_BOOTSTRAP_SERVERS` y `KAFKA_TOPIC` para usar el broker y el topic de tu productor. Los dos procesos leen desde el comienzo en cada ejecución nueva. Usa `KAFKA_STARTING_OFFSETS=latest` para observar solo eventos nuevos.

En terminales separadas, ejecuta:

```text
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
```

Envía mensajes JSON como:

```json
{"sensor_id":"S-02","temperature":33.45,"timestamp":"2026-03-09T13:00:14Z"}
```

La ventana usa el timestamp del JSON y recurre al timestamp del registro Kafka si el campo viene ausente. Se aceptan `temperature`, `temperatura` y `temp`. La consola muestra horas UTC. Para ver el cambio entre microbatches, publica un grupo de eventos, espera al menos 10 segundos y publica otro grupo con marcas de tiempo cercanas.

### Broker local para la demostración

Con Docker, inicia Kafka en modo KRaft con:

```text
docker run --rm -d --name kafka-sensores -p 127.0.0.1:9092:9092 apache/kafka:3.9.1
docker exec kafka-sensores /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensores --partitions 1 --replication-factor 1
docker exec -it kafka-sensores /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic sensores
```

En la consola del productor, pega un JSON por línea. Para detener el broker al terminar la práctica, usa `docker stop kafka-sensores`.
