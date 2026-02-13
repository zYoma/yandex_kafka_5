# Yandex Kafka Cluster (SASL_SSL + ACL)

Kafka кластер с авторизацией SASL_SSL и управлением доступом через ACL на базе KRaft mode.

## Стек технологий

| Компонент | Технология | Версия |
|-----------|------------|--------|
| Kafka | Apache Kafka | 3.4 |
| Kafka Distribution | Bitnami (legacy) | 3.4 |
| Kraft Mode | ✅ Enabled | - |
| Orchestrator | Docker Compose | - |
| Producer/Consumer | Go (sarama/confluent-kafka-go) | 1.25.4 |
| Security | SASL_plain + SSL/TLS | - |
| Authorization | ACL (StandardAuthorizer) | - |

## Архитектура кластера

### Broker Configuration (KRaft Mode)

```
┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│  kafka-0    │────────▶│  kafka-1    │────────▶│  kafka-2    │
│  Node ID: 0 │◀────────│  Node ID: 1 │◀────────│  Node ID: 2 │
│  :9094 ext  │         │  :9095 ext  │         │  :9096 ext  │
|  :9091 brk  │         │  :9091 brk  │         │  :9091 brk  │
│  :9093 ctrl │         │  :9093 ctrl │         │  :9093 ctrl │
└─────────────┘         └─────────────┘         └─────────────┘
```

### Listeners

| Listener | Port | Protocol | Purpose |
|----------|------|----------|---------|
| CONTROLLER | 9093 | SASL_SSL | KRaft controller quorum |
| BROKER | 9091 | SASL_SSL | Inter-broker communication |
| EXTERNAL | 9094/9095/9096 | SASLSSL | Client connections |

### Security

- **Authentication**: SASL_PLAIN mechanism
- **Encryption**: SSL/TLS (JKS certificates)
- **Authorization**: ACL-based (StandardAuthorizer)
- **Super User**: `admin` (без ограничений доступ)

## Пользователи

| Пользователь | Пароль | Назначение |
|--------------|--------|------------|
| admin | admin-secret | Super user (полные права) |
| client | client-secret | Общий клиент (legacy) |
| producer | producer-secret | Producer (запись сообщений) |
| consumer | consumer-secret | Consumer (чтение сообщений) |

## ACL по умолчанию

| Ресурс | Producer | Consumer |
|--------|----------|----------|
| test_topic | ✓ Write, ✓ Describe | ✓ Read, ✓ Describe |
| test_topic2 | ✓ Write, ✓ Describe | ✗ Нет доступа |

## Развертывание кластера

### Предварительные требования

```bash
docker --version  # Docker 20.10+
docker compose version  # 2.0+
go version  # Go 1.25+
```

### Шаг 1: Запуск кластера

```bash
# Клонируйте репозиторий или перейдите в директорию проекта
cd yandex_kafka_5

# Запустите кластер
docker compose up -d

# Проверьте статус
docker compose ps
```

### Шаг 2: Проверка здоровья кластера

```bash
# Проверьте логи брокеров
docker compose logs kafka-0 kafka-1 kafka-2

# Подключитесь к брокеру для проверки
docker compose exec kafka-0 kafka-broker-api-versions --bootstrap-server localhost:9091
```

### Шаг 3: Запуск приложений

```bash
# Producer и Consumer будут автоматически запущены через docker-compose
docker compose up -d consumer producer

# Проверьте логи
docker compose logs -f producer
docker compose logs -f consumer
```

## Управление топиками

### Создание топика

```bash
# С использованием скрипта
./acl/02-create-topic.sh <topic-name>

# Или вручную
docker compose exec kafka-0 kafka-topics.sh \
  --bootstrap-server localhost:9091 \
  --create \
  --topic <topic-name> \
  --partitions 3 \
  --replication-factor 3
```

### Просмотр топиков

```bash
docker compose exec kafka-0 kafka-topics.sh \
  --bootstrap-server localhost:9091 \
  --list
```

### Детали топика

```bash
docker compose exec kafka-0 kafka-topics.sh \
  --bootstrap-server localhost:9091 \
  --describe \
  --topic test_topic
```

### Удаление топика

```bash
docker compose exec kafka-0 kafka-topics.sh \
  --bootstrap-server localhost:9091 \
  --delete \
  --topic <topic-name>
```

## Управление ACL

### Создание ACL для нового топика

```bash
# Полный доступ для producer, read для consumer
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

### Просмотр ACL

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

### Удаление ACL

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

# Удалить ACL для топика
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties \
  --remove --topic <topic-name> --force
'
```

## Работа с Producer/Consumer

### Конфигурация Producer (.env.producer)

```bash
BOOTSTRAP_SERVER=kafka-0:9094,kafka-1:9095,kafka-2:9096
TOPIC=test_topic
SASL_USERNAME=producer
SASL_PASSWORD=producer-secret
SSL_CA_LOCATION=/app/ca/ca.crt
```

### Конфигурация Consumer (.env.consumer)

```bash
BOOTSTRAP_SERVER=kafka-0:9094,kafka-1:9095,kafka-2:9096
TOPIC=test_topic
GROUP_ID=test-group-1
SASL_USERNAME=consumer
SASL_PASSWORD=consumer-secret
SSL_CA_LOCATION=/app/ca/ca.crt
```

### Локальная разработка

```bash
# Запуск producer
go run cmd/producer/main.go

# Запуск consumer
go run cmd/consumer/main.go
```

## Структура проекта

```
yandex_kafka_5/
├── acl/                        # ACL скрипты
│   ├── 02-create-topic.sh     # Создание топика test_topic2
│   ├── 03-setup-acls.sh       # Настройка ACL
│   └── README.md              # Документация ACL
├── ca/                         # CA сертификаты
├── cmd/                        # Go приложения
│   ├── consumer/              # Consumer
│   └── producer/              # Producer
├── internal/                   # Внутренние пакеты
│   ├── application/           # Приложение
│   ├── infra/                 # Инфраструктура
│   └── logger/                # Логирование
├── kafka-0-creds/              # SSL для kafka-0
├── kafka-1-creds/              # SSL для kafka-1
├ kafka-2-creds/                # SSL для kafka-2
├── Dockerfile                  # Образ приложения
├── docker-compose.yml          # Docker Compose конфиг
├── .env                        # Общие переменные
├── .env.producer               # Producer переменные
├── .env.consumer               # Consumer переменные
├── go.mod                      # Go модули
└── go.sum                      # зависимости
```

## SSL/TLS Certificates

### Структура сертификатов

```
kafka-X-creds/
├── ca.crt                      # CA сертификат
├── kafka-X.crt                # Сертификат брокера
├── kafka-X.key                # Приватный ключ
├── kafka-X.p12                # PKCS12 хранилище
├── kafka.keystore.jks         # Java Keystore (symlink)
├── kafka.truststore.jks       # Java Truststore
└── kafka.sasl.jaas.conf       # JAAS конфиг для SASL
```

### Генерация сертификатов (для новых брокеров)

```bash
# Создайте директорию для брокера
mkdir -p kafka-3-creds/certs

# Сгенерируйте CSR
openssl req -new -key kafka-3.key -out kafka-3.csr -config kafka-3.cnf

# Подпишите CSR с CA
openssl x509 -req -in kafka-3.csr -CA ca/ca.crt -CAkey ca/ca.key -CAcreateserial -out kafka-3.crt -days 3650 -sha256

# Создайте PKCS12
openssl pkcs12 -export -in kafka-3.crt -inkey kafka-3.key -out kafka-3.p12 -name kafka -password pass:password

# Создайте keystore
keytool -importkeystore -srckeystore kafka-3.p12 -destkeystore kafka.keystore.jks \
  -srcstoretype PKCS12 -deststoretype JKS -srcstorepass password -deststorepass password

# Создайте truststore
keytool -importcert -keystore kafka.truststore.jks -alias ca -file ca/ca.crt \
  -storepass password -noprompt
```

## Тестирование

### Тестирование Producer

```bash
docker compose exec kafka-0 bash -c '
cat > /tmp/producer.properties << EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="producer" password="producer-secret";
ssl.truststore.location=/bitnami/kafka/config/certs/kafka.truststore.jks
ssl.truststore.password=password
ssl.keystore.location=/bitnami/kafka/config/certs/kafka.keystore.jks
ssl.keystore.password=password
ssl.key.password=password
ssl.endpoint.identification.algorithm=
EOF
echo "test message" | kafka-console-producer.sh --bootstrap-server localhost:9091 --topic test_topic --producer.config /tmp/producer.properties
'
```

### Тестирование Consumer

```bash
docker compose exec kafka-0 bash -c '
cat > /tmp/consumer.properties << EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="consumer" password="consumer-secret";
ssl.truststore.location=/bitnami/kafka/config/certs/kafka.truststore.jks
ssl.truststore.password=password
ssl.keystore.location=/bitnami/kafka/config/certs/kafka.keystore.jks
ssl.keystore.password=password
ssl.key.password=password
ssl.endpoint.identification.algorithm=
EOF
kafka-console-consumer.sh --bootstrap-server localhost:9091 --topic test_topic --consumer.config /tmp/consumer.properties --group test-group-1 --from-beginning --timeout-ms 5000 || true
'
```

## Устранение неполадок

### Брокер не запускается

```bash
# Проверьте логи
docker compose logs kafka-0

# Проверьте сертификаты
docker compose exec kafka-0 ls -la /bitnami/kafka/config/certs/

# Проверьте JAAS конфиг
docker compose exec kafka-0 cat /bitnami/kafka/config/certs/kafka.sasl.jaas.conf
```

### ACL не работает

```bash
# Убедитесь что StandardAuthorizer настроен
docker compose exec kafka-0 grep KAFKA_AUTHORIZER /opt/bitnami/kafka/config/server.properties

# Проверьте super users
docker compose exec kafka-0 grep KAFKA_SUPER_USERS /opt/bitnami/kafka/config/server.properties
```

### Consumer не может присоединиться к группе

```bash
# Убедитесь что у consumer есть права Read для группы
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
kafka-acls.sh --bootstrap-server kafka-0:9091 --command-config /tmp/client.properties --list --group test-group-1
'
```

