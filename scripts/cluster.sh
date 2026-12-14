#!/usr/bin/env bash
set -euo pipefail

BIN="${RQLITED_BIN:-$HOME/rqlite-perf-lab/bin/rqlited-baseline}"
DATA_DIR="${DATA_DIR:-$HOME/rqlite-perf-lab/cluster-data}"
EXTRA_ARGS="${EXTRA_ARGS:-}"

start_cluster() {
  stop_cluster || true
  rm -rf "$DATA_DIR"
  mkdir -p "$DATA_DIR/node1" "$DATA_DIR/node2" "$DATA_DIR/node3" "$DATA_DIR/logs"

  echo "Starting 3-node rqlite cluster using $BIN ..."
  nohup "$BIN" -node-id 1 \
    -http-addr 127.0.0.1:4001 \
    -raft-addr 127.0.0.1:4002 \
    -bootstrap-expect 3 \
    -join 127.0.0.1:4002,127.0.0.1:4004,127.0.0.1:4006 \
    $EXTRA_ARGS \
    "$DATA_DIR/node1" </dev/null > "$DATA_DIR/logs/node1.log" 2>&1 &
  echo $! > "$DATA_DIR/node1.pid"

  nohup "$BIN" -node-id 2 \
    -http-addr 127.0.0.1:4003 \
    -raft-addr 127.0.0.1:4004 \
    -bootstrap-expect 3 \
    -join 127.0.0.1:4002,127.0.0.1:4004,127.0.0.1:4006 \
    $EXTRA_ARGS \
    "$DATA_DIR/node2" </dev/null > "$DATA_DIR/logs/node2.log" 2>&1 &
  echo $! > "$DATA_DIR/node2.pid"

  nohup "$BIN" -node-id 3 \
    -http-addr 127.0.0.1:4005 \
    -raft-addr 127.0.0.1:4006 \
    -bootstrap-expect 3 \
    -join 127.0.0.1:4002,127.0.0.1:4004,127.0.0.1:4006 \
    $EXTRA_ARGS \
    "$DATA_DIR/node3" </dev/null > "$DATA_DIR/logs/node3.log" 2>&1 &
  echo $! > "$DATA_DIR/node3.pid"

  for i in $(seq 1 30); do
    if curl -fsS http://127.0.0.1:4001/readyz >/dev/null 2>&1 && \
       curl -fsS http://127.0.0.1:4003/readyz >/dev/null 2>&1 && \
       curl -fsS http://127.0.0.1:4005/readyz >/dev/null 2>&1; then
      echo "3-node cluster is READY!"
      status_cluster
      return 0
    fi
    sleep 1
  done
  echo "Cluster failed to become ready in time!"
  tail -n 30 "$DATA_DIR/logs/node1.log"
  exit 1
}

stop_cluster() {
  for p in node1 node2 node3; do
    if [ -f "$DATA_DIR/$p.pid" ]; then
      kill "$(cat "$DATA_DIR/$p.pid")" 2>/dev/null || true
      rm -f "$DATA_DIR/$p.pid"
    fi
  done
  pkill -f "rqlited-" 2>/dev/null || true
  sleep 1
}

status_cluster() {
  for port in 4001 4003 4005; do
    state=$(curl -fsS "http://127.0.0.1:$port/status" | jq -r ".store.raft.state + \" (id=\" + .store.node_id + \", leader=\" + .store.leader.addr + \")\"" 2>/dev/null || echo "DOWN")
    echo "Port $port: $state"
  done
}

leader_info() {
  for idx in 1 2 3; do
    port=$((4001 + (idx - 1) * 2))
    state=$(curl -fsS "http://127.0.0.1:$port/status" | jq -r ".store.raft.state" 2>/dev/null || echo "DOWN")
    if [ "$state" = "Leader" ]; then
      pid=$(cat "$DATA_DIR/node${idx}.pid" 2>/dev/null || echo "")
      echo "node${idx} http://127.0.0.1:${port} ${pid}"
      return 0
    fi
  done
  echo "NO_LEADER"
  return 1
}

case "${1:-status}" in
  start) start_cluster ;;
  stop) stop_cluster ;;
  status) status_cluster ;;
  leader) leader_info ;;
  *) echo "Usage: $0 {start|stop|status|leader}"; exit 1 ;;
esac
