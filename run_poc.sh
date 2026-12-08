#!/usr/bin/env bash
set -euo pipefail

DOCKER_CMD=(docker)
if ! docker info >/dev/null 2>&1; then
    DOCKER_CMD=(sudo docker)
fi
"${DOCKER_CMD[@]}" info >/dev/null
for node in node1 node2 node3 node4 node5 node6 node7 node8 node9; do
    if "${DOCKER_CMD[@]}" container inspect "clab-edge-mesh-cnp-${node}" >/dev/null 2>&1; then
        echo "Existing edge-mesh-cnp lab found. Save results and destroy it explicitly before deploying again." >&2
        exit 1
    fi
done
if [ -d results ] && [ ! -w results ]; then
    echo "results/ is not writable by this user. Fix its ownership before deploying the lab." >&2
    exit 1
fi

echo "=== [1/4] Loading batman_adv kernel module on host ==="
sudo modprobe batman_adv
sudo modprobe sch_netem
lsmod | grep batman_adv

echo "=== [2/4] Building Edge Mesh Agent Docker image (edge-mesh-poc:latest) ==="
"${DOCKER_CMD[@]}" build -t edge-mesh-poc:latest .

echo "=== [3/4] Deploying 9-Node Edge Mesh via Containerlab ==="
MESH_AUTH_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
sudo MESH_AUTH_KEY="$MESH_AUTH_KEY" \
    CNP_AUCTION_TIMEOUT="${CNP_AUCTION_TIMEOUT:-0.35}" \
    CNP_EXECUTION_TIMEOUT="${CNP_EXECUTION_TIMEOUT:-2.0}" \
    containerlab deploy -t topology.clab.yml
unset MESH_AUTH_KEY

echo "=== [4/4] Running CNP + QoS Simulation (Unified -> Partitioned) ==="
if [ "${#DOCKER_CMD[@]}" -eq 2 ]; then
    EDGE_DOCKER_SUDO=1 python3 simulate.py
else
    python3 simulate.py
fi

echo ""
echo "Simulation complete! To destroy the lab when finished, run:"
echo "  sudo containerlab destroy -t topology.clab.yml"
