#!/usr/bin/env bash

set -Eeuo pipefail

profile="${MINIKUBE_PROFILE:-wb-orders}"
namespace="wb-orders"
cpus="${MINIKUBE_CPUS:-4}"
memory="${MINIKUBE_MEMORY:-6144}"
kubernetes_version="${MINIKUBE_KUBERNETES_VERSION:-v1.35.1}"

for command in docker minikube kubectl; do
	if ! command -v "$command" >/dev/null 2>&1; then
		echo "required command is not installed: $command" >&2
		exit 1
	fi
done

minikube start \
	--profile "$profile" \
	--driver docker \
	--cpus "$cpus" \
	--memory "$memory" \
	--kubernetes-version "$kubernetes_version"

docker build \
	--build-arg SERVICE=order-service \
	--file docker/Dockerfile \
	--tag wb-orders/order-service:local .
docker build \
	--build-arg SERVICE=outbox-publisher \
	--file docker/Dockerfile \
	--tag wb-orders/outbox-publisher:local .
docker build \
	--build-arg SERVICE=order-worker \
	--file docker/Dockerfile \
	--tag wb-orders/order-worker:local .
docker build \
	--file docker/Migrations.Dockerfile \
	--tag wb-orders/migrate:local .

for image in \
	wb-orders/order-service:local \
	wb-orders/outbox-publisher:local \
	wb-orders/order-worker:local \
	wb-orders/migrate:local; do
	minikube image load --profile "$profile" "$image"
done

kubectl config use-context "$profile" >/dev/null
kubectl apply --filename deploy/k8s/namespace.yaml
kubectl apply --filename deploy/k8s/local/configmap.yaml
kubectl create secret generic wb-orders-secret \
	--namespace "$namespace" \
	--from-literal DATABASE_URL='postgres://wb_orders:wb_orders@postgres:5432/wb_orders?sslmode=disable' \
	--from-literal POSTGRES_DB=wb_orders \
	--from-literal POSTGRES_USER=wb_orders \
	--from-literal POSTGRES_PASSWORD=wb_orders \
	--dry-run=client \
	--output yaml | kubectl apply --filename -
kubectl apply --filename deploy/k8s/local/infrastructure.yaml

kubectl rollout status \
	--namespace "$namespace" \
	--timeout 300s \
	statefulset/postgres
kubectl rollout status \
	--namespace "$namespace" \
	--timeout 300s \
	deployment/kafka

kubectl delete job \
	--namespace "$namespace" \
	--ignore-not-found=true \
	wb-orders-migrate wb-orders-kafka-init
kubectl apply --filename deploy/k8s/local/jobs.yaml
kubectl wait \
	--namespace "$namespace" \
	--for condition=complete \
	--timeout 300s \
	job/wb-orders-migrate job/wb-orders-kafka-init

kubectl apply --filename deploy/k8s/local/applications.yaml
for deployment in order-service outbox-publisher order-worker; do
	kubectl rollout status \
		--namespace "$namespace" \
		--timeout 300s \
		"deployment/$deployment"
done

kubectl get pods,services,jobs --namespace "$namespace"

echo
echo "Kubernetes deployment is ready."
echo "Run 'make k8s-forward' in a separate terminal and open http://localhost:8080/."
