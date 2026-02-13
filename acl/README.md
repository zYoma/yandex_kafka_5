# ACL Настройка для Kafka

Скрипты для управления ACL (Access Control Lists) в Kafka кластере.

## Предварительные требования

Кластер должен быть запущен и у вас должен быть доступ к docker-compose.

```bash
docker compose ps  # Все сервисы должны быть active (running)
```

## Скрипты

### 02-create-topic.sh

Создает топик `test_topic2` с 3 партициями и репликацией 3.

```bash
./acl/02-create-topic.sh
```

### 03-setup-acls.sh

Настраивает ACL для топиков и consumer group. Выполняет:
- Удаляет старые ACL (если есть)
- Добавляет producer ACL (Write+Describe) для `test_topic` и `test_topic2`
- Добавляет consumer ACL (Read+Describe) для `test_topic`
- Добавляет consumer group ACL (Read+Describe) для `test-group-1`

```bash
./acl/03-setup-acls.sh
```

## Настроенные права

| Ресурс | Producer | Consumer |
|--------|----------|----------|
| test_topic | ✓ Write, ✓ Describe | ✓ Read, ✓ Describe |
| test_topic2 | ✓ Write, ✓ Describe | ✗ Нет доступа |

## Создание ACL для нового топика

```bash
docker compose exec kafka-0 bash -c '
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

# Producer ACL
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties \
  --add --allow-principal User:producer --operations Write,Describe --topic <topic-name>

# Consumer ACL
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties \
  --add --allow-principal User:consumer --operations Read,Describe --topic <topic-name>

# Consumer Group ACL
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties \
  --add --allow-principal User:consumer --operations Read,Describe --group <group-name>
'
```

## Просмотр ACL

```bash
docker compose exec kafka-0 bash -c '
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

kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --list
'
```

## Полная документация

Подробную документацию по работе с кластером смотрите в основном [README.md](../README.md)
