#!/usr/bin/env bash
set -euo pipefail

if ! command -v k3d >/dev/null 2>&1; then
    echo "k3d is required. Install it before deploying the centralized baseline." >&2
    exit 1
fi

DOCKER_CMD=(docker)
K3D_CMD=(k3d)
if ! docker info >/dev/null 2>&1; then
    DOCKER_CMD=(sudo docker)
    K3D_CMD=(sudo k3d)
fi
"${DOCKER_CMD[@]}" info >/dev/null

if "${DOCKER_CMD[@]}" container inspect k3d-edge-baseline-server-0 >/dev/null 2>&1; then
    echo "k3d cluster edge-baseline already exists. Inspect it before changing the deployment." >&2
    exit 1
fi

"${DOCKER_CMD[@]}" network inspect clab >/dev/null
"${DOCKER_CMD[@]}" container inspect clab-edge-mesh-cnp-node1 >/dev/null
if ! "${DOCKER_CMD[@]}" exec clab-edge-mesh-cnp-node1 curl -fsS --max-time 3 \
    -H 'Content-Type: application/json' \
    -d '{"target_node":"node1","action":"status"}' \
    http://127.0.0.1:8000/baseline/relay >/dev/null; then
    echo "The 9-node lab must be rebuilt with the baseline gateway before starting k3d." >&2
    exit 1
fi

gateway_ip="$("${DOCKER_CMD[@]}" inspect -f '{{(index .NetworkSettings.Networks "clab").IPAddress}}' clab-edge-mesh-cnp-node1)"
if ! [[ "$gateway_ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "Could not discover node1 management IP on the clab network." >&2
    exit 1
fi

"${DOCKER_CMD[@]}" build -t edge-mesh-poc:latest .
"${K3D_CMD[@]}" cluster create edge-baseline --servers 1 --agents 0 \
    --network clab -p '127.0.0.1:18080:8000@server:0'
"${K3D_CMD[@]}" image import edge-mesh-poc:latest -c edge-baseline
sed "s|__GATEWAY_URL__|http://${gateway_ip}:8000|" baseline/k3s-master.yaml | \
    "${DOCKER_CMD[@]}" exec -i k3d-edge-baseline-server-0 k3s kubectl apply -f -
"${DOCKER_CMD[@]}" exec k3d-edge-baseline-server-0 k3s kubectl rollout status deployment/edge-master --timeout=120s
curl -fsS http://127.0.0.1:18080/health
echo
echo "Centralized K3s baseline ready at http://127.0.0.1:18080"
