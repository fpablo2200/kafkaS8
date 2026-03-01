#!/bin/bash
set -e

echo "============================================"
echo "  Inicializando tópicos de Kafka..."
echo "============================================"

BOOTSTRAP="kafka-1:9092"

# Esperar a que Kafka esté disponible
echo "Esperando a que Kafka esté listo..."
cub kafka-ready -b "$BOOTSTRAP" 3 60

# Crear tópico: ubicaciones_vehiculos
echo "Creando tópico: ubicaciones_vehiculos"
kafka-topics --bootstrap-server "$BOOTSTRAP" \
  --create \
  --if-not-exists \
  --topic ubicaciones_vehiculos \
  --partitions 3 \
  --replication-factor 2

# Crear tópico: horarios
echo "Creando tópico: horarios"
kafka-topics --bootstrap-server "$BOOTSTRAP" \
  --create \
  --if-not-exists \
  --topic horarios \
  --partitions 3 \
  --replication-factor 2

echo ""
echo "============================================"
echo "  Tópicos creados exitosamente:"
echo "============================================"
kafka-topics --bootstrap-server "$BOOTSTRAP" --list

echo ""
echo "  Detalle de tópicos:"
kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic ubicaciones_vehiculos
kafka-topics --bootstrap-server "$BOOTSTRAP" --describe --topic horarios

echo "============================================"
echo "  Inicialización completada."
echo "============================================"
