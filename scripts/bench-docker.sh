#!/usr/bin/env bash
# Run the MiniKafka benchmarks with every process in its own container.
#
# The controller and each broker get their own container, with their own
# CPU and memory limits, their own filesystem and their own address on a
# private Docker network; the benchmark client runs in another container.
# This stands in for separate machines when real ones aren't available.
#
#   scripts/bench-docker.sh                          # full sweep (Docker must be running)
#   BROKERS="3" RFS="3" RUNS=1 scripts/bench-docker.sh   # one quick configuration
#
# Results are appended to docs/bench-results/results.csv; plot them with
#   python3 scripts/plot_bench.py docs/bench-results/results.csv
#
# Settings (environment variables):
#   BROKERS      broker counts to try          (default "1 3 5")
#   RFS          replication factors           (default "1 3"; skipped when > brokers)
#   FSYNC        fsync settings                (default "on off")
#   MODES        bench modes                   (default "throughput latency")
#   PARTITIONS   partitions per topic          (default 6)
#   PRODUCERS    throughput producers          (default 6)
#   RUNS         runs per benchmark            (default 5; the median is reported)
#   DURATION     length of each run            (default 5s)
#   CPUS         CPU limit per broker/controller container (default 1)
#   MEMORY       memory limit per broker/controller container (default 512m)
#   BENCH_CPUS   CPU limit for the benchmark client container (default 2)
#   OUT          CSV to append to              (default docs/bench-results/results.csv)
#   SETUP        label in the CSV              (default docker)
set -euo pipefail
cd "$(dirname "$0")/.."

BROKERS=${BROKERS:-"1 3 5"}
RFS=${RFS:-"1 3"}
FSYNC=${FSYNC:-"on off"}
MODES=${MODES:-"throughput latency"}
PARTITIONS=${PARTITIONS:-6}
PRODUCERS=${PRODUCERS:-6}
RUNS=${RUNS:-5}
DURATION=${DURATION:-5s}
CPUS=${CPUS:-1}
MEMORY=${MEMORY:-512m}
BENCH_CPUS=${BENCH_CPUS:-2}
OUT=${OUT:-docs/bench-results/results.csv}
SETUP=${SETUP:-docker}
IMAGE=minikafka-bench
NET=minikafka-bench

docker info >/dev/null 2>&1 || { echo "Docker isn't running: start Docker Desktop first." >&2; exit 1; }

case "$(docker info --format '{{.Architecture}}')" in
	aarch64 | arm64) GOARCH=arm64 ;;
	x86_64 | amd64) GOARCH=amd64 ;;
	*) echo "unsupported Docker architecture" >&2; exit 1 ;;
esac

echo "Building Linux/$GOARCH binaries and the $IMAGE image..."
mkdir -p build/docker "$(dirname "$OUT")"
(cd src && CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -o ../build/docker/ ./cmd/broker ./cmd/controller ./cmd/bench)
cat >build/docker/Dockerfile <<'EOF'
FROM scratch
COPY broker controller bench /
WORKDIR /data
EOF
docker build -q -t "$IMAGE" build/docker >/dev/null

containers=()
cleanup() {
	if [ ${#containers[@]} -gt 0 ]; then docker rm -f "${containers[@]}" >/dev/null 2>&1 || true; fi
	containers=()
}
trap 'cleanup; docker network rm "$NET" >/dev/null 2>&1 || true' EXIT
docker network rm "$NET" >/dev/null 2>&1 || true
docker network create "$NET" >/dev/null

limits=(--cpus "$CPUS" --memory "$MEMORY")
outdir="$(cd "$(dirname "$OUT")" && pwd)"
outfile="$(basename "$OUT")"

for n in $BROKERS; do
	for rf in $RFS; do
		[ "$rf" -le "$n" ] || continue
		for fs in $FSYNC; do
			nosync=""
			[ "$fs" = "off" ] && nosync="-nosync"
			echo "== brokers=$n rf=$rf fsync=$fs (each container: $CPUS CPU, $MEMORY)"

			peers=""
			for i in $(seq 1 "$n"); do peers="${peers:+$peers,}$i=b$i:9101"; done
			cleanup
			docker run -d --name mk-controller --network "$NET" --network-alias controller "${limits[@]}" \
				"$IMAGE" /controller -brokers "$peers" >/dev/null
			containers+=(mk-controller)
			for i in $(seq 1 "$n"); do
				docker run -d --name "mk-b$i" --network "$NET" --network-alias "b$i" "${limits[@]}" \
					"$IMAGE" /broker -id "$i" -brokers "$peers" -controller controller:9000 $nosync >/dev/null
				containers+=("mk-b$i")
			done
			sleep 3

			for mode in $MODES; do
				docker run --rm --network "$NET" --cpus "$BENCH_CPUS" -v "$outdir:/out" "$IMAGE" \
					/bench -controller controller:9000 -mode "$mode" -brokers "$n" -rf "$rf" \
					-partitions "$PARTITIONS" -producers "$PRODUCERS" $nosync \
					-runs "$RUNS" -duration "$DURATION" -out "/out/$outfile" -setup "$SETUP"
			done
			cleanup
		done
	done
done

echo "Results appended to $OUT. Plot them with:"
echo "  python3 scripts/plot_bench.py $OUT"
