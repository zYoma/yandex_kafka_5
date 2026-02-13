#!/bin/bash
# Настройка ACL для топиков

docker-compose exec kafka-0 bash -c '
set -e

cat > /tmp/client.properties << EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
ssl.truststore.location=/bitnami/kafka/config/certs/kafka.truststore.jks
ssl.truststore.password=password
ssl.keystore.location=/bitnami/kafka/config/certs/kafka.keystore.jks
ssl.keystore.password=password
ssl.key.password=password
ssl.endpoint.identification.algorithm=
EOF

# Удаляем старые ACL
echo "Удаление старых ACL..."
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --remove --topic test_topic --force 2>/dev/null || true
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --remove --topic test_topic2 --force 2>/dev/null || true
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --remove --group test-group-1 --force 2>/dev/null || true

# Для test_topic: producer (Write+Describe), consumer (Read+Describe)
echo "Настройка ACL для test_topic..."
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:producer --operation Write --topic test_topic
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:producer --operation Describe --topic test_topic
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:consumer --operation Read --topic test_topic
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:consumer --operation Describe --topic test_topic

# Для consumer group: Read (для join group) + Describe
echo "Настройка ACL для consumer group..."
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:consumer --operation Read --group test-group-1
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:consumer --operation Describe --group test-group-1

# Для test_topic2: только producer (Write+Describe)
echo "Настройка ACL для test_topic2..."
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:producer --operation Write --topic test_topic2
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --add --allow-principal User:producer --operation Describe --topic test_topic2

echo "ACL настроены"
echo ""
echo "Проверка ACL:"
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --list
'
