#!/usr/bin/env bash
set -e

echo "=== [1/4] Loading batman_adv kernel module on host ==="
sudo modprobe batman_adv
lsmod | grep batman_adv

echo "=== [2/4] Building Edge Mesh Agent Docker image (edge-mesh-poc:latest) ==="
docker build -t edge-mesh-poc:latest .

echo "=== [3/4] Deploying 5-Node Edge Mesh via Containerlab ==="
sudo containerlab deploy -t topology.clab.yml --reconfigure

echo "=== [4/4] Running CNP + QoS Simulation (Unified -> Partitioned) ==="
python3 simulate.py

echo ""
echo "Simulation complete! To destroy the lab when finished, run:"
echo "  sudo containerlab destroy -t topology.clab.yml"
