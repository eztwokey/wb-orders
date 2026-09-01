# wb-orders

`wb-orders` — учебный сервис обработки заказов на Go. Я собрал его после WB Tech School, чтобы на одном небольшом проекте проверить Transactional Outbox, at-least-once delivery, идемпотентный Kafka consumer и ограниченную конкурентность.

Проект запускается локально целиком: PostgreSQL, Kafka и три Go-приложения поднимаются через Docker Compose.

Это личный учебный проект, не официальный сервис Wildberries.

## Что реализовано

| Компонент | Ответственность |
| --- | --- |
| `order-service` | REST API, проверка запроса, создание и чтение заказов |
| `outbox-publisher` | Получение событий из PostgreSQL и публикация в Kafka |
| `order-worker` | Обработка `OrderCreated`, изменение статуса и выпуск следующего события |

```mermaid
flowchart TD
    Client[HTTP client] --> API[order-service]
    API -->|order + outbox| DB[(PostgreSQL)]
    DB --> Publisher[outbox-publisher]
    Publisher --> Kafka[(Kafka)]
    Kafka --> Worker[order-worker]
    Worker -->|status + outbox| DB
```

Основной сценарий:

1. API сохраняет заказ и `OrderCreated` в одной транзакции PostgreSQL.
2. Publisher забирает строки Outbox через `FOR UPDATE SKIP LOCKED` и отправляет их в Kafka.
3. Worker параллельно выполняет локальные проверки заказа.
4. Результат обработки, запись в `processed_events` и `OrderStatusChanged` сохраняются одной транзакцией.

Если publisher упадёт после отправки сообщения, но до обновления Outbox, Kafka может получить дубликат. Consumer ожидает такую ситуацию: уникальный ключ `(consumer_name, event_id)` не позволяет применить одно событие дважды.

## Границы учебной реализации

В проекте нет внешнего склада, службы доставки и сервиса уведомлений. В `internal/processing` находятся локальные детерминированные политики:

- проверка количества товара по заданному лимиту;
- проверка данных, необходимых для доставки;
- подготовка результата для будущего уведомления.

Они нужны для демонстрации Fan-Out/Fan-In и отмены через `context.Context`, но не создают реальные внешние side effects. Перед подключением настоящих сервисов каждой операции понадобится собственный idempotency key или отдельная Outbox-граница.

Для демонстрации Kubernetes в `deploy/k8s/local` есть полностью локальный стенд на Minikube: PostgreSQL, Kafka, миграции и три приложения. Манифесты в корне `deploy/k8s` остаются production-style шаблоном для внешней инфраструктуры. Подробности находятся в `deploy/k8s/README.md`.

## Быстрый запуск

Требования: Docker Engine с Compose plugin. Для запуска тестов вне контейнеров нужен Go 1.26.

```bash
git clone git@github.com:eztwokey/wb-orders.git
cd wb-orders
docker compose up -d --build
docker compose ps -a
```

У `postgres` и `kafka` должен быть статус `healthy`. Контейнеры `migrate` и `kafka-init` завершаются с кодом 0 — это одноразовые задачи, а не постоянно работающие сервисы.

Проверка готовности приложений:

```bash
curl -fsS http://localhost:8080/ready
curl -fsS http://localhost:8081/ready
curl -fsS http://localhost:8082/ready
```

Простой веб-интерфейс для создания и получения заказов доступен по адресу:

<http://localhost:8080/>

Он встроен в `order-service`, не использует внешние библиотеки и обращается к тому же REST API.

## Проверка полного сценария

```bash
curl -i -X POST http://localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: local-demo-1' \
  -d '{
    "customer_id": "3f2b598f-bcaf-41f0-a4f4-7e80dc93d49a",
    "warehouse_id": "1e734f9d-1855-4b60-a428-1645946878e1",
    "items": [
      {"sku": "keyboard-01", "quantity": 1, "unit_price_minor": 129900},
      {"sku": "mouse-01", "quantity": 2, "unit_price_minor": 49900}
    ]
  }'
```

Ответ содержит новый `id`. Сразу после создания статус будет `PENDING`, затем worker переведёт заказ в `CONFIRMED` или `FAILED`:

```bash
curl -fsS http://localhost:8080/api/v1/orders/ORDER_ID
```

Корреляцию одного заказа можно проверить в логах:

```bash
docker compose logs --no-color order-service outbox-publisher order-worker | grep ORDER_ID
```

## Тесты

```bash
make fmt-check
go vet ./...
go test ./...
go test -race ./...
```

Интеграционные тесты используют настоящие PostgreSQL и Kafka:

```bash
make integration-up
docker compose up -d --wait postgres kafka
make test-integration
```

Остановка приложений:

```bash
docker compose down
```

Данные PostgreSQL сохраняются в Docker volume. Для полного удаления локальных данных используется `docker compose down -v`.

## Локальный Kubernetes

Требования: Docker, `kubectl` и Minikube. Перед запуском освободите порт 8080, если Docker Compose уже работает:

```bash
docker compose down
make k8s-up
make k8s-status
```

В отдельном терминале откройте доступ к API и встроенной веб-странице:

```bash
make k8s-forward
```

После этого интерфейс доступен по адресу <http://localhost:8080/>. Остановка окружения и полное удаление кластера:

```bash
make k8s-down
make k8s-delete-cluster
```

Скрипт создаёт Secret с демонстрационными учётными данными непосредственно в локальном кластере. Пароль в Git не хранится; для удалённого или production-развёртывания нужны отдельные секреты.

## Дополнительные материалы

- `api/openapi.yaml` — контракт HTTP API;
- `docs/architecture.md` — транзакционные границы и обработка сбоев;
- `docs/adr` — зафиксированные архитектурные решения;
- `.gitlab-ci.yml` — pipeline для GitLab mirror: форматирование, линтеры, тесты, сборка, публикация контейнеров и ручной deploy через GitLab Kubernetes Agent.

Логи приложений имеют JSON-формат. Каждый процесс также предоставляет `/health`, `/ready` и `/metrics` и корректно завершает работу по `SIGTERM` или `SIGINT`.
