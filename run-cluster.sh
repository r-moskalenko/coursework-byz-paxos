#!/usr/bin/env bash
# Builds everything, generates keys, starts the cluster from cluster.properties and runs one client.
# Usage: ./run-cluster.sh [byzantine-acceptor-id]   e.g. ./run-cluster.sh 4
set -euo pipefail
cd "$(dirname "$0")"
BAD="${1:-}"
V=1.0-SNAPSHOT

mvn -q -B package -DskipTests
java -jar Common/target/Common-$V-all.jar cluster.properties
mkdir -p logs data

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

for id in 1 2 3 4; do
  fault=NONE; [[ "$id" == "$BAD" ]] && fault=BYZANTINE
  java -jar Acceptor/target/Acceptor-$V-all.jar --config cluster.properties --id $id --fault $fault \
       --state data/acceptor-$id.state > logs/acceptor-$id.log 2>&1 & pids+=($!)
done
for id in 101 102; do
  java -jar Proposer/target/Proposer-$V-all.jar --config cluster.properties --id $id > logs/proposer-$id.log 2>&1 & pids+=($!)
done
java -jar Learner/target/Learner-$V-all.jar --config cluster.properties --id 201 > logs/learner-201.log 2>&1 & pids+=($!)

sleep 3
java -jar Client/target/Client-$V-all.jar --config cluster.properties --value "${VALUE:-42}"
grep -h "DECIDED" logs/learner-201.log || true
