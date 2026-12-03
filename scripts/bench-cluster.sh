#!/usr/bin/env bash
# Run the MiniKafka scaling benchmarks on separate machines.
#
# For every combination of broker count, replication factor and fsync
# setting, this starts a fresh controller and brokers (each on its own
# host, over SSH), runs `bench -controller ...` for each mode from this
# machine, appends the results to a CSV, and shuts everything down.
#
# On GHC machines (your AFS home is the same on all of them, so the
# binaries built here are visible everywhere):
#
#   cd ~/minikafka            # the repo
#   kinit                     # if ssh between GHC machines asks for a password
#   HOSTS="ghc51 ghc52 ghc53 ghc54 ghc55 ghc56" scripts/bench-cluster.sh
#
# The first host runs the controller and host i runs broker i, so 5 brokers
# need 6 hosts. With fewer hosts, brokers wrap around and share machines
# (the script warns). Run the script itself from a machine that isn't in
# HOSTS, so the benchmark client doesn't compete with a broker.
#
# Everything on one machine (to try the script, or for laptop numbers):
#
#   LOCAL=1 scripts/bench-cluster.sh
#
# Settings (environment variables):
#   HOSTS        space-separated host names (ignored with LOCAL=1)
#   DOMAIN       appended to short host names (default .ghc.andrew.cmu.edu)
#   BROKERS      broker counts to try     (default "1 3 5")
#   RFS          replication factors      (default "1 3"; skipped when > brokers)
#   FSYNC        fsync settings           (default "on off")
#   MODES        bench modes              (default "throughput latency")
#   PARTITIONS   partitions per topic     (default 6)
#   PRODUCERS    throughput producers     (default 6)
#   RUNS         runs per benchmark       (default 5; the median is reported)
#   DURATION     length of each run       (default 5s)
#   OUT          CSV to append to         (default docs/bench-results/results.csv)
#   SETUP        label in the CSV         (default ghc, or local with LOCAL=1)
#   BASE_PORT    first port to use        (default: random in 20000-39999)
#   DATA         data directory on each host, on local disk, not AFS
#                (default /tmp/minikafka-bench-$USER)
set -euo pipefail

cd "$(dirname "$0")/.."
REPO=$(pwd)
LOCAL=${LOCAL:-0}
DOMAIN=${DOMAIN:-.ghc.andrew.cmu.edu}
BROKERS=${BROKERS:-"1 3 5"}
RFS=${RFS:-"1 3"}
FSYNC=${FSYNC:-"on off"}
MODES=${MODES:-"throughput latency"}
PARTITIONS=${PARTITIONS:-6}
PRODUCERS=${PRODUCERS:-6}
RUNS=${RUNS:-5}
DURATION=${DURATION:-5s}
OUT=${OUT:-docs/bench-results/results.csv}
BASE_PORT=${BASE_PORT:-$((20000 + RANDOM % 20000))}
USER=${USER:-$(id -un)}
DATA=${DATA:-/tmp/minikafka-bench-$USER}
if [[ $LOCAL == 1 ]]; then
	SETUP=${SETUP:-local}
	HOSTS=localhost
else
	SETUP=${SETUP:-ghc}
	: "${HOSTS:?set HOSTS to the machines to use, e.g. HOSTS=\"ghc51 ghc52 ghc53 ghc54\"}"
fi

# Full host names, so every machine can reach every other.
read -r -a HOSTLIST <<<"$HOSTS"
for i in "${!HOSTLIST[@]}"; do
	h=${HOSTLIST[$i]}
	if [[ $LOCAL != 1 && $h != *.* ]]; then
		HOSTLIST[$i]=$h$DOMAIN
	fi
done

echo "Building binaries into $REPO/bin ..."
mkdir -p bin "$(dirname "$OUT")"
(cd src && go build -o ../bin/ ./cmd/controller ./cmd/broker ./cmd/bench)

# on HOST CMD...: run a command on a host and print its output.
on() {
	local host=$1
	shift
	if [[ $LOCAL == 1 ]]; then
		bash -c "$*"
	else
		ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$host" "$*"
	fi
}

# start HOST NAME CMD...: start a long-running server in the background on
# HOST and remember its PID so stop_all can kill it.
STARTED=()
start() {
	local host=$1 name=$2
	shift 2
	local dir=$DATA/$RUN_ID
	local pid
	# Only the server goes in the background (";" rather than "&&" before
	# it), and it gets none of this command's output, so on/ssh returns
	# as soon as the PID is printed.
	pid=$(on "$host" "mkdir -p $dir; cd $REPO || exit 1; nohup $* > $dir/$name.log 2>&1 < /dev/null & echo \$!")
	STARTED+=("$host:$pid")
}

stop_all() {
	for entry in "${STARTED[@]+"${STARTED[@]}"}"; do
		on "${entry%%:*}" "kill ${entry##*:} 2>/dev/null || true" || true
	done
	STARTED=()
	# Remove this configuration's data on every host.
	for host in $(printf '%s\n' "${HOSTLIST[@]}" | sort -u); do
		on "$host" "rm -rf $DATA/$RUN_ID" || true
	done
}
trap 'stop_all' EXIT

port=$BASE_PORT
for n in $BROKERS; do
	if [[ $LOCAL != 1 && ${#HOSTLIST[@]} -lt $((n + 1)) ]]; then
		echo "warning: $n brokers but only ${#HOSTLIST[@]} hosts; some will share a machine" >&2
	fi
	for rf in $RFS; do
		((rf > n)) && continue
		for fs in $FSYNC; do
			RUN_ID="b$n-rf$rf-fsync$fs-$$"
			ctl_host=${HOSTLIST[0]}
			ctl_port=$port
			port=$((port + 1))

			# Broker i on host i (wrapping around), each on its own port.
			list="" hosts=() ports=()
			for ((i = 1; i <= n; i++)); do
				h=${HOSTLIST[$((i % ${#HOSTLIST[@]}))]}
				hosts+=("$h")
				ports+=("$port")
				list+="${list:+,}$i=$h:$port"
				port=$((port + 1))
			done

			nosync=""
			[[ $fs == off ]] && nosync="-nosync"
			echo
			echo "=== $n brokers, rf=$rf, fsync $fs (controller $ctl_host:$ctl_port) ==="
			start "$ctl_host" controller "bin/controller -addr :$ctl_port -dir $DATA/$RUN_ID/controller -brokers $list"
			for ((i = 1; i <= n; i++)); do
				start "${hosts[$((i - 1))]}" "broker$i" \
					"bin/broker -id $i -dir $DATA/$RUN_ID/b$i -controller $ctl_host:$ctl_port -brokers $list $nosync"
			done
			sleep 3 # let every broker register with the controller

			for mode in $MODES; do
				bin/bench -controller "$ctl_host:$ctl_port" -mode "$mode" \
					-brokers "$n" -rf "$rf" -partitions "$PARTITIONS" -producers "$PRODUCERS" \
					$nosync -runs "$RUNS" -duration "$DURATION" -out "$OUT" -setup "$SETUP"
			done
			stop_all
		done
	done
done

echo
echo "Results appended to $OUT. Plot them with:"
echo "  python3 scripts/plot_bench.py $OUT"
