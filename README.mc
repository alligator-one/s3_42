# S3-хранилище и S3 Proxy в Kubernetes: полное руководство

---

## Содержание

1. [Зачем нужны S3 и S3 Proxy](#1-зачем-нужны-s3-и-s3-proxy)
2. [Архитектура решения](#2-архитектура-решения)
3. [Создание S3-хранилища (MinIO)](#3-создание-s3-хранилища-minio)
4. [Создание S3 Proxy (nginx)](#4-создание-s3-proxy-nginx)
5. [Работа с файлами через curl](#5-работа-с-файлами-через-curl)
6. [Администрирование](#6-администрирование)
7. [Интеграция с ClickHouse](#7-интеграция-с-clickhouse)

---

## 1. Зачем нужны S3 и S3 Proxy

### 1.1 Что такое S3

Amazon S3 (Simple Storage Service) — объектное хранилище. Данные хранятся как **объекты** в **бакетах** (bucket). Каждый объект — это файл + метаданные. Доступ — через HTTP API (REST).

**Ключевые понятия:**

```
S3 Storage
├── bucket "documents"
│   ├── reports/2026/q1.pdf       ← объект (ключ = путь)
│   ├── reports/2026/q2.pdf
│   └── images/logo.png
├── bucket "backups"
│   ├── db/2026-05-01.dump
│   └── db/2026-05-02.dump
└── bucket "static"
    ├── css/style.css
    └── js/app.js
```

| Понятие | Описание |
|---------|----------|
| **Bucket** | Контейнер для объектов (аналог директории верхнего уровня). Имя уникально глобально. |
| **Object** | Файл + метаданные. Размер до 5 TB. Идентифицируется ключом (key). |
| **Key** | Полный путь к объекту внутри бакета (например, `reports/2026/q1.pdf`). |
| **Region** | Физическая локация данных (для AWS). У MinIO — один регион. |

### 1.2 Зачем S3 нужен

| Сценарий | Почему S3 |
|----------|-----------|
| **Хранение файлов приложения** | Горизонтально масштабируется, не требует POSIX, дешевле блочных дисков |
| **Бэкапы БД** | Надёжность (replication), дешевизна холодового хранения, версионирование |
| **Статика веб-сайтов** | Прямая раздача через HTTP, CDN интеграция |
| **Data Lake** | Централизованное хранение для аналитики (Spark, ClickHouse, Presto) |
| **Логи и аудио/видео** | Неограниченный объём, lifecycle policies для архивации |
| **Артефакты CI/CD** | Docker-образы, бинарники, отчёты сборки |

### 1.3 Зачем MinIO (локальный S3)

MinIO — S3-совместимое хранилище с открытым исходным кодом. Полная реализация S3 API.

```
AWS S3 (облако)                    MinIO (on-premise / Kubernetes)
─────────────────                  ─────────────────────────────────
Платный, $0.023/GB/мес             Бесплатный (open source)
Доступ через интернет              Доступ внутри кластера (быстро)
Настраиваемые IAM роли             Встроенные политики (readwrite, readonly...)
Глобальная репликация              Распределённый режим (erasure coding)
Нужен интернет                     Работает офлайн
```

**Зачем MinIO в Kubernetes:**
- Разработка и тестирование без AWS
- Данные не покидают периметр (GDPR, безопасность)
- Нулевая стоимость хранения
- Низкая латентность (данные в том же кластере)
- Совместимость с AWS S3 API — можно мигрировать

### 1.4 Зачем нужен S3 Proxy

S3 Proxy — промежуточный слой между клиентами и S3-хранилищем.

```
Без Proxy:                              С Proxy:

Клиент ──► S3 (MinIO)                  Клиент ──► S3 Proxy ──► S3 (MinIO)
   (нужен Access Key)                     (нужен только Bearer Token)
   (нужен Secret Key)                     (Proxy сам подписывает запросы)
   (клиент знает о S3 внутренностях)     (клиент не знает про S3)
```

**Причины использования S3 Proxy:**

| Причина | Описание |
|---------|----------|
| **Безопасность** | S3 credentials (Access Key / Secret Key) не передаются клиентам. Proxy подписывает запросы. |
| **Абстракция** | Клиенты работают с простым REST API, не зная деталей S3 протокола. |
| **Авторизация** | Proxy проверяет свои токены (Bearer, JWT), RBAC — независимо от S3 IAM. |
| **Кеширование** | Proxy кеширует часто запрашиваемые файлы (nginx proxy_cache). |
| **Rate Limiting** | Ограничение частоты запросов на уровне Proxy. |
| **Логирование** | Единая точка аудита: кто, когда, какой файл скачивал. |
| **Преобразование** | Proxy может менять формат (ресайз картинок, конвертация PDF). |
| **Сокрытие инфраструктуры** | Клиенты не видят внутренние адреса S3-серверов. |

**Архитектура с Proxy:**

```
┌────────────┐     Bearer Token     ┌───────────────┐    S3 Signature    ┌──────────────┐
│  Клиент A  │ ──────────────────── │               │ ──────────────────►│              │
│  (curl)    │  PUT /upload/bkt/f   │  nginx S3     │  PUT /bkt/f        │  MinIO       │
└────────────┘                      │  Proxy        │  + AWS Signature   │  (S3)        │
                                    │               │                    │              │
┌────────────┐                      │  - проверка   │                    │  bucket:     │
│  Приложение│ ──────────────────── │    токена     │ ──────────────────►│  test-bucket │
│  (pod)     │  GET /files/bkt/f    │  - логирование│  GET /bkt/f        │  nginx-proxy │
└────────────┘                      │  - кеширование│                    │              │
                                    └───────────────┘                    └──────────────┘
```

---

## 2. Архитектура решения

### Компоненты

```
Namespace: s3-demo
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  ┌──────────────────┐        ┌──────────────────┐              │
│  │   nginx-s3-proxy │        │      minio        │              │
│  │                  │        │                   │              │
│  │  :8080           │───────►│  :9000 (S3 API)   │              │
│  │                  │        │  :9001 (Console)   │              │
│  │  Bearer token    │        │                   │              │
│  │  авторизация     │        │  PVC: 5Gi         │              │
│  │                  │        │  User: appuser     │              │
│  │  ConfigMap:      │        │  Bucket:           │              │
│  │   nginx.conf     │        │   - test-bucket    │              │
│  └──────────────────┘        │   - nginx-proxy    │              │
│                               └──────────────────┘              │
│  ┌──────────────────┐                                           │
│  │   Secret:        │                                           │
│  │   s3-proxy-token │                                           │
│  │   Bearer token:  │                                           │
│  │    s3-proxy-...  │                                           │
│  │   S3 access key: │                                           │
│  │    s3proxy-access│                                           │
│  └──────────────────┘                                           │
└─────────────────────────────────────────────────────────────────┘
```

### Поток запроса

```
1. Клиент → nginx: PUT /upload/test-bucket/report.pdf
   Заголовок: Authorization: Bearer s3-proxy-bearer-token-demo-2026
   Тело: содержимое файла

2. nginx проверяет Bearer token
   ✓ Токен совпадает → пропускаем
   ✗ Токен неверный → 401 Unauthorized

3. nginx → MinIO: PUT /test-bucket/report.pdf
   (проксирует запрос в S3)

4. MinIO сохраняет файл → 200 OK

5. nginx → Клиент: 200 OK
   Заголовок: X-S3-Proxy: nginx-s3-proxy
```

---

## 3. Создание S3-хранилища (MinIO)

### 3.1 Создание namespace

```bash
kubectl create namespace s3-demo
```

### 3.2 Деплой MinIO

**Файл `s3/minio.yaml`:**

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: minio
  namespace: s3-demo
spec:
  replicas: 1
  strategy:
    type: Recreate          # Важно: только 1 под, чтобы не потерять PVC
  selector:
    matchLabels:
      app: minio
  template:
    metadata:
      labels:
        app: minio
    spec:
      containers:
        - name: minio
          image: minio/minio:RELEASE.2024-11-07T00-52-20Z
          args: ["server", "--console-address", ":9001", "/data"]
          ports:
            - name: api         # S3 API порт
              containerPort: 9000
            - name: console     # Web-консоль управления
              containerPort: 9001
          env:
            - name: MINIO_ROOT_USER
              value: "minioadmin"           # Root пользователь
            - name: MINIO_ROOT_PASSWORD
              value: "minioadmin123"        # Root пароль (в production — из Secret)
          resources:
            requests:
              memory: "256Mi"
              cpu: "100m"
            limits:
              memory: "512Mi"
              cpu: "500m"
          readinessProbe:
            httpGet:
              path: /minio/health/live
              port: api
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: minio-data
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: minio-data
  namespace: s3-demo
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 5Gi
---
apiVersion: v1
kind: Service
metadata:
  name: minio
  namespace: s3-demo
spec:
  selector:
    app: minio
  ports:
    - name: api
      port: 9000
    - name: console
      port: 9001
```

**Применение:**

```bash
kubectl apply -f s3/minio.yaml
kubectl -n s3-demo wait deployment minio \
  --for=condition=Available --timeout=120s
```

### 3.3 Создание бакета и пользователя

```bash
# Запуск mc (MinIO Client) внутри пода MinIO
kubectl exec -n s3-demo deployment/minio -- sh -c "
  mc alias set local http://localhost:9000 minioadmin minioadmin123 && \
  mc mb local/test-bucket && \
  mc anonymous set public local/test-bucket && \
  mc admin user add local appuser appsecret123 && \
  mc admin policy attach local readwrite --user appuser
"
```

**Команды `mc`:**

| Команда | Описание |
|---------|----------|
| `mc alias set` | Настроить подключение к MinIO |
| `mc mb` | Создать бакет |
| `mc anonymous set public` | Разрешить публичный доступ (для демо) |
| `mc admin user add` | Создать нового пользователя |
| `mc admin policy attach` | Назначить политику (readwrite / readonly / diagnostics) |
| `mc ls` | Список бакетов/объектов |
| `mc cp` | Копировать файл |
| `mc rm` | Удалить объект |

### 3.4 Создание Access Key (токен для S3 API)

```bash
kubectl exec -n s3-demo deployment/minio -- sh -c "
  mc alias set local http://localhost:9000 minioadmin minioadmin123 && \
  mc admin user svcacct add local appuser \
    --access-key 's3proxy-access' \
    --secret-key 's3proxy-secret-key-demo-token'
"
```

**Результат:**
```
Access Key: s3proxy-access
Secret Key: s3proxy-secret-key-demo-token
Expiration: no-expiry
```

---

## 4. Создание S3 Proxy (nginx)

### 4.1 Конфигурация nginx

nginx работает как reverse proxy:
- Принимает HTTP-запросы от клиентов
- Проверяет Bearer-токен в заголовке `Authorization`
- Проксирует запрос к MinIO (S3 API)
- Возвращает результат клиенту

**Роуты:**

| Endpoint | Метод | Описание |
|----------|-------|----------|
| `/health` | GET | Health check (без авторизации) |
| `/files/<bucket>/<key>` | GET | Скачать файл |
| `/upload/<bucket>/<key>` | PUT | Загрузить файл |
| `/delete/<bucket>/<key>` | DELETE | Удалить файл |
| `/list/<bucket>` | GET | Список файлов в бакете |

### 4.2 Файлы манифестов

**Secret с токеном (`s3-proxy-token`):**

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: s3-proxy-token
  namespace: s3-demo
type: Opaque
stringData:
  token: "s3-proxy-bearer-token-demo-2026"
  s3-access-key: "s3proxy-access"
  s3-secret-key: "s3proxy-secret-key-demo-token"
```

**ConfigMap с nginx.conf:**

Ключевая часть — проверка Bearer-токена:

```nginx
# Проверка: заголовок Authorization должен быть "Bearer <token>"
if ($http_authorization != "Bearer s3-proxy-bearer-token-demo-2026") {
    return 401 '{"error":"unauthorized","message":"Missing or invalid Bearer token"}';
}
```

Полный конфиг см. в файле `s3/nginx-s3-deploy.yaml`.

**Deployment + Service:**

```bash
kubectl apply -f s3/nginx-s3-deploy.yaml
kubectl -n s3-demo wait deployment nginx-s3-proxy \
  --for=condition=Available --timeout=60s
```

---

## 5. Работа с файлами через curl

### 5.1 Настройка переменных

```bash
# Адрес S3 Proxy (изнутри кластера)
S3_PROXY="http://nginx-s3-proxy.s3-demo.svc.cluster.local:8080"

# Bearer token для авторизации
TOKEN="s3-proxy-bearer-token-demo-2026"

# Или через port-forward (снаружи кластера)
kubectl port-forward -n s3-demo svc/nginx-s3-proxy 18080:8080 &
S3_PROXY="http://127.0.0.1:18080"
```

### 5.2 Загрузка файла (Upload)

```bash
# Загрузить текстовый файл
curl -X PUT "${S3_PROXY}/upload/test-bucket/hello.txt" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: text/plain" \
  -d "Hello, S3 Proxy!"

# Загрузить JSON-файл
curl -X PUT "${S3_PROXY}/upload/test-bucket/config.json" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"app":"demo","version":"1.0","date":"2026-05-01"}'

# Загрузить бинарный файл
curl -X PUT "${S3_PROXY}/upload/test-bucket/image.png" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: image/png" \
  --data-binary @/path/to/image.png

# Загрузить большой файл (multipart)
curl -X PUT "${S3_PROXY}/upload/test-bucket/archive.tar.gz" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/gzip" \
  --data-binary @archive.tar.gz
```

**Ожидаемый ответ:** HTTP 200, пустое тело.

### 5.3 Скачивание файла (Download)

```bash
# Скачать текстовый файл
curl "${S3_PROXY}/files/test-bucket/hello.txt" \
  -H "Authorization: Bearer ${TOKEN}"
# Вывод: Hello, S3 Proxy!

# Скачать и сохранить в файл
curl "${S3_PROXY}/files/test-bucket/config.json" \
  -H "Authorization: Bearer ${TOKEN}" \
  -o config.json

# Скачать бинарный файл
curl "${S3_PROXY}/files/test-bucket/image.png" \
  -H "Authorization: Bearer ${TOKEN}" \
  -o image.png
```

### 5.4 Список файлов в бакете

```bash
curl "${S3_PROXY}/list/test-bucket" \
  -H "Authorization: Bearer ${TOKEN}"
```

**Ответ (XML):**
```xml
<ListBucketResult>
  <Name>test-bucket</Name>
  <Contents>
    <Key>hello.txt</Key>
    <Size>14</Size>
    <LastModified>2026-05-01T01:42:03.803Z</LastModified>
  </Contents>
  <Contents>
    <Key>config.json</Key>
    <Size>57</Size>
    <LastModified>2026-05-01T01:43:00.275Z</LastModified>
  </Contents>
</ListBucketResult>
```

### 5.5 Удаление файла

```bash
curl -X DELETE "${S3_PROXY}/delete/test-bucket/hello.txt" \
  -H "Authorization: Bearer ${TOKEN}"
```

### 5.6 Попытка без токена → 401

```bash
# Без токена — доступ запрещён
curl "${S3_PROXY}/files/test-bucket/hello.txt"
# → {"error":"unauthorized","message":"Missing or invalid Bearer token. Use: Authorization: Bearer <token>"}

# С неверным токеном
curl "${S3_PROXY}/files/test-bucket/hello.txt" \
  -H "Authorization: Bearer wrong-token"
# → {"error":"unauthorized","message":"Missing or invalid Bearer token..."}
```

### 5.7 Скрипт для тестирования всех операций

```bash
#!/bin/bash
set -e
S3_PROXY="http://127.0.0.1:18080"
TOKEN="s3-proxy-bearer-token-demo-2026"
BUCKET="test-bucket"

echo "=== Upload ==="
curl -s -X PUT "${S3_PROXY}/upload/${BUCKET}/test.txt" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: text/plain" \
  -d "Test file $(date)"
echo " (uploaded)"

echo "=== Download ==="
curl -s "${S3_PROXY}/files/${BUCKET}/test.txt" \
  -H "Authorization: Bearer ${TOKEN}"
echo ""

echo "=== List ==="
curl -s "${S3_PROXY}/list/${BUCKET}" \
  -H "Authorization: Bearer ${TOKEN}" | grep -o '<Key>[^<]*</Key>'

echo "=== Delete ==="
curl -s -X DELETE "${S3_PROXY}/delete/${BUCKET}/test.txt" \
  -H "Authorization: Bearer ${TOKEN}"
echo " (deleted)"

echo "=== Auth check (should fail) ==="
curl -s -w "HTTP %{http_code}\n" "${S3_PROXY}/files/${BUCKET}/test.txt"
```

---

## 6. Администрирование

### 6.1 Мониторинг

```bash
# Статус подов
kubectl get pods -n s3-demo -o wide

# Логи MinIO
kubectl logs -n s3-demo deployment/minio --tail=100

# Логи nginx proxy
kubectl logs -n s3-demo deployment/nginx-s3-proxy --tail=100

# Использование диска MinIO
kubectl exec -n s3-demo deployment/minio -- sh -c "
  mc alias set local http://localhost:9000 minioadmin minioadmin123 && \
  mc admin info local
"
```

### 6.2 Управление бакетами

```bash
# Создать бакет
kubectl exec -n s3-demo deployment/minio -- \
  mc mb local/new-bucket

# Удалить бакет (должен быть пустым)
kubectl exec -n s3-demo deployment/minio -- \
  mc rb local/old-bucket

# Список бакетов
kubectl exec -n s3-demo deployment/minio -- \
  mc ls local

# Политика доступа бакета
kubectl exec -n s3-demo deployment/minio -- \
  mc anonymous get local/test-bucket

# Версионирование
kubectl exec -n s3-demo deployment/minio -- \
  mc version enable local/test-bucket
```

### 6.3 Управление пользователями

```bash
# Список пользователей
kubectl exec -n s3-demo deployment/minio -- \
  mc admin user list local

# Создать пользователя (readonly)
kubectl exec -n s3-demo deployment/minio -- \
  sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin123 && \
         mc admin user add local reader readerpass123 && \
         mc admin policy attach local readonly --user reader"

# Удалить пользователя
kubectl exec -n s3-demo deployment/minio -- \
  mc admin user remove local appuser

# Создать временный Access Key
kubectl exec -n s3-demo deployment/minio -- \
  sh -c "mc alias set local http://localhost:9000 minioadmin minioadmin123 && \
         mc admin user svcacct add local appuser \
           --access-key 'temp-key-001' \
           --secret-key 'temp-secret-001-value' \
           --expiry-duration 24h"
```

### 6.4 Масштабирование

MinIO в standalone-режиме (1 под) поддерживает до ~10 Gbps. Для большей производительности:

**Distributed MinIO (4+ ноды):**
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: minio-distributed
spec:
  replicas: 4
  # Каждый под хранит свою часть данных (erasure coding)
```

### 6.5 Бэкап

```bash
# Экспорт бакета
kubectl exec -n s3-demo deployment/minio -- \
  mc mirror local/test-bucket /backup/test-bucket-$(date +%Y%m%d)

# Бэкап PVC (snapshot)
cat <<EOF | kubectl apply -f -
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: minio-backup-$(date +%Y%m%d)
  namespace: s3-demo
spec:
  source:
    persistentVolumeClaimName: minio-data
EOF
```

---

## 7. Интеграция с ClickHouse

### 7.1 Использование S3 как хранилище ClickHouse

ClickHouse может хранить данные в S3 (разгрузка локальных дисков):

```sql
-- Таблица с данными на S3
CREATE TABLE demo.events_s3 (
    event_id UUID,
    event_type String,
    message String,
    value Float64,
    timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (timestamp, event_type)
SETTINGS
    storage_policy = 's3_main';   -- требует настройки storage_policy в config.xml
```

### 7.2 Экспорт/Импорт через S3 функции

```sql
-- Экспорт таблицы в S3
INSERT INTO FUNCTION s3(
    'http://minio.s3-demo.svc.cluster.local:9000/test-bucket/events.csv',
    's3proxy-access',
    's3proxy-secret-key-demo-token',
    'CSVWithNames'
) SELECT * FROM demo.events;

-- Импорт из S3
INSERT INTO demo.events_backup
SELECT * FROM s3(
    'http://minio.s3-demo.svc.cluster.local:9000/test-bucket/events.csv',
    's3proxy-access',
    's3proxy-secret-key-demo-token',
    'CSVWithNames',
    'event_id UUID, event_type String, message String, value Float64, timestamp DateTime'
);

-- Запрос напрямую к S3 (без создания таблицы)
SELECT count(), event_type
FROM s3(
    'http://minio.s3-demo.svc.cluster.local:9000/test-bucket/events.csv',
    's3proxy-access',
    's3proxy-secret-key-demo-token',
    'CSVWithNames',
    'event_id UUID, event_type String, message String, value Float64, timestamp DateTime'
)
GROUP BY event_type;
```

### 7.3 S3 как бакет для бэкапов ClickHouse

```bash
# Настроить clickhouse-backup для работы с MinIO
kubectl exec -n clickhouse chi-demo-ch-cluster-demo-cluster-shard0-0-0 -- \
  bash -c 'cat > /etc/clickhouse-backup/backup.yaml <<EOF
general:
  remote_storage: s3
  backups_to_keep_remote: 7
s3:
  endpoint: "http://minio.s3-demo.svc.cluster.local:9000"
  bucket: "test-bucket"
  access_key: "s3proxy-access"
  secret_key: "s3proxy-secret-key-demo-token"
  path: "clickhouse-backups"
EOF'

# Создать и загрузить бэкап
kubectl exec -n clickhouse chi-demo-ch-cluster-demo-cluster-shard0-0-0 -- \
  clickhouse-backup create remote:backup-$(date +%Y%m%d)
```

---

## Приложение: Все файлы проекта

```
flux-demo/
└── s3/
    ├── minio.yaml              # MinIO deployment + PVC + Service
    └── nginx-s3-deploy.yaml    # Secret + ConfigMap + nginx Deployment + Service
```

## Приложение: Шпаргалка по curl

```bash
TOKEN="s3-proxy-bearer-token-demo-2026"
PROXY="http://nginx-s3-proxy.s3-demo.svc.cluster.local:8080"

# Upload
curl -X PUT "${PROXY}/upload/test-bucket/file.txt" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: text/plain" \
  -d "content"

# Download
curl "${PROXY}/files/test-bucket/file.txt" \
  -H "Authorization: Bearer ${TOKEN}"

# List
curl "${PROXY}/list/test-bucket" \
  -H "Authorization: Bearer ${TOKEN}"

# Delete
curl -X DELETE "${PROXY}/delete/test-bucket/file.txt" \
  -H "Authorization: Bearer ${TOKEN}"
```
