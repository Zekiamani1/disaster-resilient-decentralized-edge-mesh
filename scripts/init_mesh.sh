#!/usr/bin/env bash
set -e

NODE_ID="${NODE_ID:-node1}"
MESH_IP="${MESH_IP:-10.10.0.1}"
NETEM_DELAY="${NETEM_DELAY:-15ms}"
NETEM_JITTER="${NETEM_JITTER:-5ms}"
NETEM_LOSS="${NETEM_LOSS:-5%}"

echo "[${NODE_ID}] Initializing BATMAN-adv mesh interface bat0 (${MESH_IP}/24)..."

# Create bat0 interface if not already present
if ! ip link show bat0 >/dev/null 2>&1; then
    ip link add name bat0 type batadv
fi

# Set OGM (Originator Message) interval to 1000ms for faster convergence on partition
batctl meshif bat0 it 1000

# Attach all containerlab data interfaces (eth1, eth2, eth3...) to bat0
for iface_path in /sys/class/net/eth*; do
    iface=$(basename "$iface_path")
    if [ "$iface" = "eth0" ]; then
        continue
    fi

    echo "[${NODE_ID}] Adding ${iface} to bat0 with wireless netem (delay ${NETEM_DELAY} ± ${NETEM_JITTER}, loss ${NETEM_LOSS})"
    ip link set dev "$iface" up
    batctl meshif bat0 if add "$iface"

    # Apply wireless link emulation (netem delay + packet loss)
    tc qdisc replace dev "$iface" root netem delay "$NETEM_DELAY" "$NETEM_JITTER" loss "$NETEM_LOSS"
done

# Configure IP and bring up bat0
ip addr flush dev bat0
ip addr add "${MESH_IP}/24" broadcast 10.10.0.255 dev bat0
ip link set dev bat0 up

echo "[${NODE_ID}] Starting Edge Application & Mesh CNP Agent on ${MESH_IP}:8000..."
nohup python3 -m uvicorn agent.main:app --host 0.0.0.0 --port 8000 > /var/log/edge_agent.log 2>&1 &

echo "[${NODE_ID}] Ready."
