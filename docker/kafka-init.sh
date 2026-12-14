#!/bin/bash
# Crea los tópicos de Kafka (si ya existen no pasa nada).
set -e
K=/opt/kafka/bin
until $K/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; do
  echo "Esperando a Kafka..."; sleep 3
done
for t in casos-reportados clima alertas-riesgo; do
  $K/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$t" --partitions 1 --replication-factor 1
done
$K/kafka-topics.sh --bootstrap-server kafka:9092 --list
echo "Kafka listo"
