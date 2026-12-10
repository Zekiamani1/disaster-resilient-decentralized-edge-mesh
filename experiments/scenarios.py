import argparse
import time

from simulate import docker_exec, ping_reachable

# Interface pairs exactly match topology.clab.yml. Always alter both ends.
LINKS = (
    (("node1", "eth1"), ("node2", "eth1")),
    (("node2", "eth2"), ("node3", "eth1")),
    (("node1", "eth2"), ("node3", "eth2")),
    (("node3", "eth4"), ("node6", "eth1")),
    (("node6", "eth2"), ("node7", "eth1")),
    (("node7", "eth2"), ("node1", "eth3")),
    (("node4", "eth1"), ("node5", "eth1")),
    (("node5", "eth3"), ("node8", "eth1")),
    (("node8", "eth2"), ("node9", "eth1")),
    (("node9", "eth2"), ("node4", "eth3")),
    (("node2", "eth3"), ("node4", "eth2")),
    (("node3", "eth3"), ("node5", "eth2")),
)
SCENARIOS = {
    "unified": (),
    "one_bridge": (10,),
    "split": (10, 11),
    "isolate_node1": (10, 11, 0, 2, 5),
    "isolate_node4": (10, 11, 6, 9),
}


def components(scenario: str) -> list[set[str]]:
    """Expected connectivity groups after disabling the chosen links."""
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario: {scenario}")
    neighbors = {f"node{i}": set() for i in range(1, 10)}
    for index, ((left, _), (right, _)) in enumerate(LINKS):
        if index not in SCENARIOS[scenario]:
            neighbors[left].add(right)
            neighbors[right].add(left)
    groups = []
    remaining = set(neighbors)
    while remaining:
        group = set()
        pending = [min(remaining)]
        while pending:
            node = pending.pop()
            if node not in group:
                group.add(node)
                pending.extend(neighbors[node] - group)
        remaining -= group
        groups.append(group)
    return groups


def probe(scenario: str) -> tuple[bool, str]:
    """Check each group's representative can reach members and no other group."""
    def reachable(source: str, target: str) -> bool:
        # A single two-packet ICMP probe can lose both packets under netem.
        return any(ping_reachable(source, target) for _ in range(3))

    groups = components(scenario)
    failures = []
    for group in groups:
        source = min(group)
        for target in group - {source}:
            if not reachable(source, target):
                failures.append(f"{source}->{target} expected up")
    for left_index, left in enumerate(groups):
        for right in groups[left_index + 1:]:
            a, b = min(left), min(right)
            if reachable(a, b) or reachable(b, a):
                failures.append(f"{a}<->{b} expected down")
    return not failures, "; ".join(failures) if failures else f"{len(groups)} expected component(s) ready"


def apply(scenario: str, loss_pct: float | None = None) -> dict:
    """Restore hardifs, then detach and disable the selected link pairs."""
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario: {scenario}")
    if loss_pct is not None and not 0 <= loss_pct <= 25:
        raise ValueError("loss_pct must be 0..25")
    started = time.monotonic()
    for pair in LINKS:
        for node, iface in pair:
            docker_exec(node, ["sh", "-c",
                'ip link set dev "$1" up || exit; '
                '[ -L "/sys/class/net/$1/master" ] || ip link set dev "$1" master bat0',
                "sh", iface], timeout_s=5)
    if loss_pct is not None:
        for node in (f"node{i}" for i in range(1, 10)):
            loss = f"{loss_pct:g}%"
            docker_exec(node, ["sh", "-c",
                'for path in /sys/class/net/eth*; do iface=${path##*/}; '
                '[ "$iface" = eth0 ] && continue; '
                'tc qdisc replace dev "$iface" root netem delay "$NETEM_DELAY" "$NETEM_JITTER" loss "$1" || exit; '
                'done', "sh", loss], timeout_s=10)
    for index in SCENARIOS[scenario]:
        for node, iface in LINKS[index]:
            docker_exec(node, ["ip", "link", "set", "dev", iface, "nomaster"], timeout_s=5)
            docker_exec(node, ["ip", "link", "set", "dev", iface, "down"], timeout_s=5)
    return {"scenario": scenario, "loss_pct": loss_pct, "change_duration_ms": round((time.monotonic() - started) * 1000, 2)}


def restore() -> dict:
    """Bring every link up and restore each node's configured netem profile."""
    result = apply("unified")
    for node in (f"node{i}" for i in range(1, 10)):
        docker_exec(node, ["sh", "-c",
            'for path in /sys/class/net/eth*; do iface=${path##*/}; '
            '[ "$iface" = eth0 ] && continue; '
            'tc qdisc replace dev "$iface" root netem delay "$NETEM_DELAY" "$NETEM_JITTER" loss "$NETEM_LOSS" || exit; '
            'done'], timeout_s=10)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=(*SCENARIOS, "restore"))
    parser.add_argument("--loss-pct", type=float)
    args = parser.parse_args()
    print(restore() if args.scenario == "restore" else apply(args.scenario, args.loss_pct))


if __name__ == "__main__":
    main()
