#!/bin/sh
# Start one three-node Valkey cluster per pytest-xdist worker, for
# docker-compose.gcb.yml. Cluster N listens on ports 7000+10N to 7002+10N,
# where tests/xdist_isolation.py points worker gwN. Creates /tmp/clusters-ready
# once every cluster is up, then waits on the servers.
set -eu

clusters=${CLUSTERS:-1}
if [ "$clusters" -lt 1 ]; then
    clusters=1
fi

ip=$(hostname -i)
ip=${ip%% *}

rm -f nodes-*.conf
n=0
while [ "$n" -lt "$clusters" ]; do
    base=$((7000 + n * 10))
    ports="$base $((base + 1)) $((base + 2))"
    set --
    for port in $ports; do
        valkey-server --port "$port" --protected-mode no --cluster-enabled yes \
            --cluster-config-file "nodes-$port.conf" --save '' &
        set -- "$@" "$ip:$port"
    done
    for port in $ports; do
        until valkey-cli -p "$port" ping >/dev/null 2>&1; do
            sleep 0.1
        done
    done
    valkey-cli --cluster create "$@" --cluster-yes
    n=$((n + 1))
done

touch /tmp/clusters-ready
wait
