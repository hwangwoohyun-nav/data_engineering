#!/usr/bin/env bash
set -euo pipefail
kubectl --context "${LEARN_KUBE_CONTEXT:-kind-learn}" delete ns learn-deltalake --ignore-not-found
