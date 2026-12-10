#!/usr/bin/env bash
set -euo pipefail

NODE_ID="${NODE_ID:-node1}"
MESH_IP="${MESH_IP:-10.10.0.1}"
NETEM_DELAY="${NETEM_DELAY:-15ms}"
NETEM_JITTER="${NETEM_JITTER:-5ms}"
NETEM_LOSS="${NETEM_LOSS:-5%}"
AGENT_READY_TIMEOUT_SECONDS="${AGENT_READY_TIMEOUT_SECONDS:-30}"
if ! [[ "$AGENT_READY_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
    echo "AGENT_READY_TIMEOUT_SECONDS must be a positive integer" >&2
    exit 1
fi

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

# Classify emergency UDP traffic on the mesh interface before BATMAN forwarding.
# Default traffic uses the lowest PRIO band; alert and encoded voice use band 0.
tc qdisc replace dev bat0 root handle 1: prio bands 3 priomap 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2
# EF DSCP includes SOS CNP datagrams and the emergency service sockets.
tc filter add dev bat0 protocol ip parent 1: prio 1 u32 match ip tos 0xb8 0xfc flowid 1:1
for port in 10000 10001; do
    tc filter add dev bat0 protocol ip parent 1: prio 1 u32 \
        match ip protocol 17 0xff match ip dport "$port" 0xffff flowid 1:1
done

echo "[${NODE_ID}] Starting Edge Application & Mesh CNP Agent on ${MESH_IP}:8000..."
nohup python3 -m uvicorn agent.main:app --host 0.0.0.0 --port 8000 > /var/log/edge_agent.log 2>&1 &
agent_pid=$!
deadline_seconds=$((SECONDS + AGENT_READY_TIMEOUT_SECONDS))

while ((SECONDS < deadline_seconds)); do
    if curl -fsS --max-time 2 http://127.0.0.1:8000/status >/dev/null 2>&1; then
        echo "[${NODE_ID}] Ready."
        exit 0
    fi
    if ! kill -0 "$agent_pid" 2>/dev/null; then
        break
    fi
    sleep 1
done

echo "[${NODE_ID}] Agent failed to become ready within ${AGENT_READY_TIMEOUT_SECONDS}s." >&2
tail -n 80 /var/log/edge_agent.log >&2 || true
exit 1
