#!/bin/bash
# Создание топика test_topic2

docker-compose exec kafka-0 kafka-topics.sh \
  --bootstrap-server localhost:9094 \
  --command-config /dev/stdin \
  --create \
  --if-not-exists \
  --topic test_topic2 \
  --partitions 3 \
  --replication-factor 3 \
  --config retention.ms=604800000 << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.username=admin
sasl.password=admin-secret
ssl.ca.location=/bitnami/kafka/config/certs/ca.crt
ssl.endpoint.identification.algorithm=none
EOF

echo "Топик test_topic2 создан"
