#!/usr/bin/env bash
set -e

LAB_PREFIX="clab-edge-mesh-cnp"
ACTION="${1:-partition}"
DOCKER_CMD=(docker)
if [ "${EDGE_DOCKER_SUDO:-0}" = "1" ]; then
    DOCKER_CMD=(sudo docker)
fi

if [ "$ACTION" = "partition" ]; then
    echo ">>> Partitioning mesh into Cluster 1 {node1, node2, node3, node6, node7} and Cluster 2 {node4, node5, node8, node9}..."
    # Tear down inter-cluster bridge links: node2:eth3 <-> node4:eth2 and node3:eth3 <-> node5:eth2
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node2" ip link set dev eth3 down
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node4" ip link set dev eth2 down
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node3" ip link set dev eth3 down
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node5" ip link set dev eth2 down
    echo ">>> Links torn down. Waiting 3s for BATMAN-adv originator tables to converge..."
    sleep 3
elif [ "$ACTION" = "heal" ]; then
    echo ">>> Healing mesh partition between Cluster 1 and Cluster 2..."
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node2" ip link set dev eth3 up
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node4" ip link set dev eth2 up
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node3" ip link set dev eth3 up
    "${DOCKER_CMD[@]}" exec "${LAB_PREFIX}-node5" ip link set dev eth2 up
    echo ">>> Links restored. Waiting 3s for BATMAN-adv convergence..."
    sleep 3
else
    echo "Usage: $0 [partition|heal]"
    exit 1
fi
