# Kubernetes manifests

Этот каталог содержит шаблон развёртывания трёх приложений, а не готовый локальный Kubernetes-стенд.

Перед применением необходимы:

1. доступный из namespace `wb-orders` PostgreSQL;
2. Kafka по адресу, указанному в `configmap.yaml`;
3. созданные Kafka topics из `configmap.yaml`;
4. Secret `wb-orders-secret` с настоящим `DATABASE_URL`;
5. registry с собранными образами приложений и миграций;
6. image pull secret `gitlab-registry`, если registry закрытый.

Файлы содержат placeholder `registry.gitlab.com/your-gitlab-namespace/...`. Job в `.gitlab-ci.yml` заменяет его на `CI_REGISTRY_IMAGE` перед применением manifests.

Пример создания Secret нельзя применять без замены значений:

```bash
cp deploy/k8s/secret.example /tmp/wb-orders-secret.yaml
# Отредактировать /tmp/wb-orders-secret.yaml и не добавлять его в Git.
```

Deploy job сделан ручным. Это не позволяет случайно запустить развёртывание без настроенного кластера и переменной `KUBE_CONFIG`.
