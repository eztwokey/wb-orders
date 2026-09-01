# Kubernetes manifests

## Локальный стенд Minikube

Каталог `local` содержит самодостаточный учебный стенд:

- PostgreSQL и постоянный том;
- Kafka в KRaft-режиме;
- Jobs для миграций и создания topics;
- `order-service`, `outbox-publisher` и `order-worker`;
- Services, health probes и resource limits.

Запуск выполняется из корня проекта:

```bash
docker compose down
make k8s-up
make k8s-status
```

Скрипт создаёт профиль Minikube `wb-orders` с Kubernetes 1.35.1, собирает локальные образы, загружает их в кластер и ждёт готовности всех компонентов. Рекомендуемая версия локального `kubectl` — 1.35.1. Для доступа к приложению запустите в отдельном терминале:

```bash
make k8s-forward
```

Интерфейс и API будут доступны по адресу <http://localhost:8080/>.

Удалить namespace или весь локальный кластер можно командами:

```bash
make k8s-down
make k8s-delete-cluster
```

Локальный скрипт сам создаёт Secret с демонстрационными значениями. Файл с паролем в Git не хранится. Настоящие пароли и токены в Git добавлять нельзя.

## GitLab CI/CD

Pipeline выполняет форматирование, lint, unit/integration/race tests, собирает бинарники и публикует четыре образа в GitLab Container Registry. Job `deploy-local-minikube` запускается вручную только для default branch.

Deploy использует GitLab Kubernetes Agent с именем `wb-orders-local`. Его разрешения описаны в `.gitlab/agents/wb-orders-local/config.yaml`. После установки агента в локальный Minikube job применяет те же manifests, но заменяет локальные имена образов на образы текущего commit SHA из GitLab Registry.

Перед ручным deploy в GitLab необходимо создать masked CI/CD variable `K8S_POSTGRES_PASSWORD`. Для демонстрационного стенда используйте случайное значение, состоящее из латинских букв и цифр. Pipeline создаст Kubernetes Secret во время развёртывания.

Если Container Registry закрыт, namespace также должен содержать `imagePullSecret`, а Deployments должны ссылаться на него. Для публичного учебного проекта образы можно оставить доступными для чтения.

## Production-style шаблон

Файлы непосредственно в `deploy/k8s` не поднимают PostgreSQL и Kafka. Для их применения нужны внешняя инфраструктура, настоящий `wb-orders-secret`, созданные Kafka topics и доступ к registry. Placeholder `registry.gitlab.com/your-gitlab-namespace/...` необходимо заменить на адрес реального registry.

Пример Secret нельзя применять без замены значений:

```bash
cp deploy/k8s/secret.example /tmp/wb-orders-secret.yaml
# Отредактировать файл и не добавлять его в Git.
```
