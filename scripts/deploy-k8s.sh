#!/usr/bin/env bash
# Cria o cluster kind, constrói/carrega a imagem e aplica os manifestos.
# Requer: docker, kind, kubectl.
set -euo pipefail
cd "$(dirname "$0")/.."
CLUSTER=chat
IMAGE=chat-app:1.0

kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --config k8s/kind-config.yaml

docker build -t "$IMAGE" .
kind load docker-image "$IMAGE" --name "$CLUSTER"

# metrics-server (necessário ao HPA). No kind o kubelet usa certificado autoassinado.
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.1/components.yaml
kubectl -n kube-system patch deployment metrics-server --type=json \
  -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' || true

kubectl apply -f k8s/configmap.yaml -f k8s/redis.yaml -f k8s/app.yaml -f k8s/hpa.yaml
kubectl rollout status deployment/redis --timeout=120s
kubectl rollout status deployment/chat  --timeout=120s
kubectl get pods,svc,hpa -o wide
echo; echo "Aplicação: http://127.0.0.1:8080"
