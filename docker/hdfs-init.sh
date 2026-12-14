#!/bin/bash
# Crea las zonas de HDFS y sube los CSV de la parte A a /raw.
set -e
FS="-fs hdfs://namenode:8020"
echo "Esperando a que HDFS salga de safe mode..."
until hdfs dfsadmin $FS -safemode get 2>/dev/null | grep -q "OFF"; do sleep 3; done
until [ "$(hdfs dfsadmin $FS -report 2>/dev/null | grep -c '^Name:')" -ge 1 ]; do
  echo "Esperando al datanode..."; sleep 3
done

hdfs dfs $FS -mkdir -p /raw /raw/stream /processed /models
hdfs dfs $FS -put -f /datos/casos.csv /datos/clima.csv /datos/satelite.csv /datos/provincias.csv /raw/
hdfs dfs $FS -chmod -R 777 /raw /processed /models
echo "Estructura de HDFS:"
hdfs dfs $FS -ls -R / | grep -v "/raw/stream/" | head -40
echo "HDFS listo"
