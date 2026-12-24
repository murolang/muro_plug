#!/usr/bin/env bash
# HTTP/2 and HTTP/1.1 hello-world with h2load: muro_plug vs Bandit vs Cowboy.
#
# The same BenchHello.Plug answers every request. Each server is booted
# fresh for every run (MIX_ENV=prod, pinned with taskset), given a
# discarded warmup, then measured with h2load -c 64 -t 4 -D 10. Runs are
# interleaved across servers, and the median of BENCH_RUNS is reported.
#
#   bench/h2load.sh                       # every protocol, muro_plug, Bandit, and Cowboy
#   BENCH_SERVERS="muro bandit cowboy" BENCH_PROTOS="tls-h2-m100 h2c-m100" bench/h2load.sh
#
# BENCH_TREES names extra muro_plug checkouts to compare, as label=path
# pairs, e.g. BENCH_TREES="before=/path/to/old/muro_plug". Each checkout
# needs this bench/ directory (bench/lib, bench/config, bench/mix.exs).
# The tree this script lives in is the label "muro". "bandit" and
# "cowboy" are that same tree with BENCH_SERVER set. Any other label is
# started as muro_plug.
#
# Needs h2load (nghttp2), openssl and taskset. H2LOAD names the binary.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
H2LOAD="${H2LOAD:-h2load}"
PORT="${BENCH_PORT:-4017}"
WARM="${BENCH_WARM:-3}"
DURATION="${BENCH_D:-10}"
RUNS="${BENCH_RUNS:-5}"
CLIENTS="${BENCH_C:-64}"
THREADS="${BENCH_T:-4}"
SERVER_CPUS="${BENCH_SERVER_CPUS:-0-3}"
LOAD_CPUS="${BENCH_LOAD_CPUS:-4-7}"
OUT="${BENCH_OUT:-/tmp/h2load-bench}"
PROTOS="${BENCH_PROTOS:-tls-h2-m1 tls-h2-m100 h2c-m1 h2c-m100 tls-h1 h1}"
SERVERS="${BENCH_SERVERS:-muro bandit cowboy}"
TREES="${BENCH_TREES:-}"

export MIX_ENV=prod
mkdir -p "$OUT"

# label -> bench directory
declare -A DIRS
DIRS[muro]="$ROOT"
DIRS[bandit]="$ROOT"
DIRS[cowboy]="$ROOT"
for pair in $TREES; do
  DIRS["${pair%%=*}"]="${pair#*=}/bench"
done

echo "governor=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
echo "server_cpus=$SERVER_CPUS load_cpus=$LOAD_CPUS port=$PORT"
echo "h2load=$("$H2LOAD" --version)"
echo "elixir=$(elixir --version | tr '\n' ' ')"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -nodes -days 1 -subj /CN=127.0.0.1 -addext subjectAltName=IP:127.0.0.1 \
  -keyout "$OUT/server.key" -out "$OUT/server.pem" >/dev/null 2>&1

declare -A COMPILED
for label in "${!DIRS[@]}"; do
  dir="${DIRS[$label]}"
  if [[ -n "${COMPILED[$dir]+x}" ]]; then
    continue
  fi
  COMPILED[$dir]=1
  echo "compiling $dir"
  (cd "$dir" && mix deps.get >/dev/null && mix compile >/dev/null)
done

SERVER_PID=""
stop_server() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 25); do kill -0 "$SERVER_PID" 2>/dev/null || break; sleep 0.2; done
    kill -9 "$SERVER_PID" 2>/dev/null || true
  fi
  SERVER_PID=""
  for _ in $(seq 1 50); do
    ss -ltn | awk '{print $4}' | grep -Eq ":${PORT}$" || return 0
    sleep 0.1
  done
}
trap stop_server EXIT

start_server() {
  local label="$1" scheme="$2" server
  case "$label" in
    bandit|cowboy) server="$label" ;;
    *) server=muro ;;
  esac
  stop_server
  (cd "${DIRS[$label]}" &&
    BENCH_SERVER="$server" BENCH_MODE=plug BENCH_PORT="$PORT" BENCH_SCHEME="$scheme" \
      BENCH_CERT="$OUT/server.pem" BENCH_KEY="$OUT/server.key" \
      exec taskset -c "$SERVER_CPUS" mix run --no-halt) \
    >"$OUT/server-$label.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    ss -ltn | awk '{print $4}' | grep -Eq ":${PORT}$" && return 0
    kill -0 "$SERVER_PID" 2>/dev/null || { tail -40 "$OUT/server-$label.log" >&2; return 1; }
    sleep 0.1
  done
  echo "server did not listen ($label)" >&2
  return 1
}

# proto -> scheme, h2load flags, URL
proto_scheme() { case "$1" in tls-*) echo https ;; *) echo http ;; esac; }
proto_args() {
  case "$1" in
    tls-h2-m1) echo "-m 1 https://127.0.0.1:$PORT/" ;;
    tls-h2-m100) echo "-m 100 https://127.0.0.1:$PORT/" ;;
    h2c-m1) echo "-m 1 http://127.0.0.1:$PORT/" ;;
    h2c-m100) echo "-m 100 http://127.0.0.1:$PORT/" ;;
    tls-h1) echo "--h1 https://127.0.0.1:$PORT/" ;;
    h1) echo "--h1 http://127.0.0.1:$PORT/" ;;
    *) echo "unknown protocol $1" >&2; return 1 ;;
  esac
}

h2() { # duration, then the protocol's flags
  local d="$1"; shift
  taskset -c "$LOAD_CPUS" "$H2LOAD" -c "$CLIENTS" -t "$THREADS" -D "$d" "$@"
}

RESULTS="$OUT/results.tsv"
: >"$RESULTS"
echo "load=$(cut -d' ' -f1 /proc/loadavg) $(date -Iseconds)"

for proto in $PROTOS; do
  scheme="$(proto_scheme "$proto")"
  # shellcheck disable=SC2046
  args=($(proto_args "$proto"))
  for run in $(seq 1 "$RUNS"); do
    for label in $SERVERS ${TREES:+$(for p in $TREES; do echo "${p%%=*}"; done)}; do
      start_server "$label" "$scheme"
      h2 "$WARM" "${args[@]}" >/dev/null 2>&1 || true
      f="$OUT/$proto-$label-$run.txt"
      h2 "$DURATION" "${args[@]}" >"$f" 2>&1
      rps="$(sed -n 's/^finished in .*, \([0-9.]*\) req\/s.*/\1/p' "$f")"
      fail="$(sed -n 's/^requests: .* \([0-9]*\) failed, \([0-9]*\) errored, \([0-9]*\) timeout.*/\1+\2+\3/p' "$f")"
      mean="$(sed -n 's/^time for request: *[^ ]* *[^ ]* *\([^ ]*\) .*/\1/p' "$f")"
      load="$(cut -d' ' -f1 /proc/loadavg)"
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$proto" "$label" "$run" "$rps" "$fail" "$mean" "$load" | tee -a "$RESULTS"
      stop_server
    done
  done
done

echo
echo "median req/s (failed+errored+timeout summed over runs must be 0)"
python3 - "$RESULTS" <<'PY'
import sys, statistics, collections
rows = collections.defaultdict(list)
for line in open(sys.argv[1]):
    proto, label, run, rps, fail, mean, load = line.rstrip("\n").split("\t")
    rows[(proto, label)].append((float(rps), sum(int(x) for x in fail.split("+")), mean))
for (proto, label), v in rows.items():
    print(f"{proto:12} {label:8} median={statistics.median(x[0] for x in v):>10,.0f}  "
          f"bad={sum(x[1] for x in v)}  runs={[round(x[0]) for x in v]}")
PY
