#!/usr/bin/env bash
# A2b, generalised to n hops: does the trace context survive a chain of proxies?
#
#   load-gen -> hop-1 -> ... -> hop-n -> fake-upstream
#
# Each hop is a Traefik native binary with no tracing configured (it forwards
# headers as-is), HTTPS with HTTP/2 on every link, pooled connections. Each hop
# runs from its own copy of the binary named hop-k: two instances of one
# executable were seen with a wrong destination port in the agent's output, so
# observation points are told apart by service name, not by port.
#
# One agent (OBI or Beyla, see agent.sh) instruments every hop and
# fake-upstream. load-gen puts each request's id in its path (-truth-in-path,
# evaluation only). hn_analyze.py scores the 2n + 1 observation points of a
# cell: each hop's inbound server span and outbound client span, and
# fake-upstream's inbound span.
#
# Run as your normal user, from m0-harness/:
#   AGENT_BIN=/path/to/obi-or-beyla TRAEFIK_BIN=/path/to/traefik scripts/hn-propagation.sh
# Phase 1 (your user) builds into a fresh run directory and records hashes.
# Phase 2 re-executes this script under sudo (the agent needs root).
#
# Environment:
#   HOPS      hop counts to run, in order (default "1 2 3 5")
#   REQUESTS  requests per cell (default 5000), CONCURRENCY (default 100)
#   STRIP_N   if set, also run a negative-control cell with STRIP_N hops where
#             hop-2 strips traceparent (default 2; empty to skip)
#   TAIL      unscored tail requests per cell (default 50)
#   HOP_KIND  traefik (default: forwards headers itself) or relay (cmd/relay:
#             new outbound request, no header copied -- the agent alone can
#             carry context across it). STRIP_N applies to traefik only.
#   HOP_KINDS per-hop kinds, overriding HOP_KIND, e.g. "relay traefik"
#   STRIP_HOP hop whose Traefik strips traceparent in every regular cell (0: none)
#   FRESH_HOP relay hop that sets a fresh traceparent (-fresh-traceparent; 0: none)
#   UNINSTRUMENTED_HOPS  hops left out of the agent's port selection, e.g. "1"
#   BAGGAGE   1: load-gen also sends a baggage entry (A2c)
#   LG_MASK   1: measured and tail requests carry no traceparent (load-gen -mask),
#             the chain-level negative control; warm-up is not masked
#   CONTEXT_PROPAGATION  agent context propagation: empty (default) leaves the
#             agent's own default (disabled in OBI v0.14.0 and Beyla v3.38.0:
#             the agent reads context, never writes it); headers, tcp, all
#   CPU_SAMPLE  1: record CPU use every second while the measured requests run:
#             per core (cpu-cores.txt, mpstat) and per process, every process on
#             the host (cpu-procs.txt, pidstat), to tell a busy host from the agent
#   LOAD_CORES  cores kept busy by cpu-load while the measured requests run: a
#             known, reproducible foreign load (default 0: none)
#   WARM_REQUESTS  requests load-gen sends first, at the measured concurrency and
#             through the same connections, before the measured ones (default
#             10 x CONCURRENCY; logged to warmup-inproc.jsonl, never scored)
#   LG_HTTP1  1: load-gen sends HTTP/1.1 on keep-alive connections, at most
#             CONCURRENCY of them (load-gen -http1; phase 4, 4a). Default 0: HTTP/2
#   LG_CONNS  HTTP/2 connections load-gen spreads its requests over, in turn
#             (load-gen -conns; phase 4, 4b). Default 1, as before phase 4
#   HOP_UPSTREAM_PROTO  h2 (default) or h1: the protocol Traefik hops use towards
#             the next hop (a serversTransport with disableHTTP2); Traefik only
#   HOP_MAX_IDLE  with h1, idle connections a Traefik hop keeps per upstream
#             (maxIdleConnsPerHost; default CONCURRENCY): fewer, and HTTP/1.1
#             connections close and reopen, so four-tuples churn
#   BPF_STATS 1: kernel eBPF statistics on while the measured requests run
#             (kernel.bpf_stats_enabled, restored after), bpftool prog show -j
#             written before and after them: bpf-before.json, bpf-after.json
#             (phase 4, gate G4a). Default 0
#   PROBE_TCP_SEQ  1: run stream-probe on fake-upstream's port while the cell runs
#             (journal/, decoded into probe.jsonl once it stops: the TCP sequence
#             number of each message, both ends);
#             needs HOP_UPSTREAM_PROTO=h1, clang, and root even with NO_AGENT=1
#             (phase 4, 4c). Default 0
#   PROBE_BOTH  1: with PROBE_TCP_SEQ=1, the probe also watches the hop's own
#             port and keeps both directions (requests read and responses sent
#             by the hop, its calls and their answers): the recipe on the
#             probe's events (phase 4 spec 8.13). Needs HOPS=1. Default 0
#   FU_STREAM_OFFSETS  1: fake-upstream logs each request's position in the raw
#             stream (-stream-offsets), the truth the probe's offsets are judged
#             against; needs HOP_UPSTREAM_PROTO=h1. It hides fake-upstream's
#             connection from an agent's Go instrumentation (server spans
#             without address): for cells without an agent. Default 0
#   BPF_HEADERS  directory with vmlinux.h and libbpf's vendor/ headers for
#             building the probe (default cmd/strong-tier-probe/bpf; see README)
#   NO_AGENT  1: run the chain without any agent (control cells); needs no
#             root, so phase 2 runs as your user and AGENT_BIN is not needed
#   PLAINTEXT  1: the whole chain in clear, HTTP/1.1 without TLS (spec 8.28.3, for
#             tools that cannot read TLS); Traefik hops only, needs
#             HOP_UPSTREAM_PROTO=h1 and FU_STREAM_OFFSETS=1. Default 0
#   HOLD_BEFORE_TRAFFIC  seconds to wait after the chain and fake-upstream start,
#             before any request (default 0). For an outside tool that probes a
#             process only some time after it starts (DeepFlow: 60 s; spec 8.28)
#   RUN_BASE  where run directories go (default: runs/ next to the repository)
#   RUN_DIR
set -euo pipefail

# shellcheck source=agent.sh
source "$(dirname "${BASH_SOURCE[0]}")/agent.sh"

HOPS=${HOPS:-1 2 3 5}
REQUESTS=${REQUESTS:-5000}
CONCURRENCY=${CONCURRENCY:-100}
STRIP_N=${STRIP_N-2}
TAIL=${TAIL:-50}
HOP_KIND=${HOP_KIND:-traefik}
BAGGAGE=${BAGGAGE:-0}
NO_AGENT=${NO_AGENT:-0}
CONTEXT_PROPAGATION=${CONTEXT_PROPAGATION:-}
HOP_KINDS=${HOP_KINDS:-}
STRIP_HOP=${STRIP_HOP:-0}
FRESH_HOP=${FRESH_HOP:-0}
HOLD_BEFORE_TRAFFIC=${HOLD_BEFORE_TRAFFIC:-0}
PLAINTEXT=${PLAINTEXT:-0}
UNINSTRUMENTED_HOPS=${UNINSTRUMENTED_HOPS:-}
LG_MASK=${LG_MASK:-0}
CPU_SAMPLE=${CPU_SAMPLE:-0}
LOAD_CORES=${LOAD_CORES:-0}
WARM_REQUESTS=${WARM_REQUESTS:-$((10 * CONCURRENCY))}
LG_HTTP1=${LG_HTTP1:-0}
LG_CONNS=${LG_CONNS:-1}
HOP_UPSTREAM_PROTO=${HOP_UPSTREAM_PROTO:-h2}
HOP_MAX_IDLE=${HOP_MAX_IDLE:-$CONCURRENCY}
BPF_STATS=${BPF_STATS:-0}
PROBE_TCP_SEQ=${PROBE_TCP_SEQ:-0}
FU_STREAM_OFFSETS=${FU_STREAM_OFFSETS:-0}
PROBE_BOTH=${PROBE_BOTH:-0}
BPF_HEADERS=${BPF_HEADERS:-cmd/strong-tier-probe/bpf}

# fake-upstream logs stream positions only when asked (4c, truth for the probe).
FU_FLAGS=()
if [[ $FU_STREAM_OFFSETS == 1 ]]; then FU_FLAGS=(-stream-offsets); fi
if [[ $PLAINTEXT == 1 ]]; then FU_FLAGS+=(-plaintext); fi
SCHEME=https
[[ $PLAINTEXT != 1 ]] || SCHEME=http

# probe_args <cell-dir> <bin-dir> <fake-upstream-port> [<hop-port>]: stream-probe's
# flags, in PROBE_ARGS. Under load the probe only copies into its journal (raw
# segments); decoding is done once it has stopped (decode_args), so writing
# never slows reading. With PROBE_BOTH=1, the hop's port too, both directions.
probe_args() {
	if ((PROBE_BOTH)); then
		PROBE_ARGS=(-obj "$2/probe.o" -ports "$4,$3" -both-directions -journal "$1/journal")
	else
		PROBE_ARGS=(-obj "$2/probe.o" -port "$3" -journal "$1/journal")
	fi
}

# decode_args <cell-dir> <fake-upstream-port> [<hop-port>]: the journal into
# probe.jsonl, in DECODE_ARGS.
decode_args() {
	if ((PROBE_BOTH)); then
		DECODE_ARGS=(-decode -journal "$1/journal" -ports "$3,$2" -out "$1/probe.jsonl")
	else
		DECODE_ARGS=(-decode -journal "$1/journal" -port "$2" -out "$1/probe.jsonl")
	fi
}

die() { echo "error: $*" >&2; exit 1; }

build() {
	[[ $(id -u) -ne 0 ]] || die "run phase 1 as your normal user (it calls sudo itself)"
	[[ $BPF_STATS == [01] ]] || die "BPF_STATS must be 0 or 1"
	! ((BPF_STATS && NO_AGENT)) || die "BPF_STATS=1 measures the agent's programs: it needs an agent"
	! ((BPF_STATS)) || command -v bpftool >/dev/null || die "BPF_STATS=1 needs bpftool"
	[[ $LG_HTTP1 == [01] && $LG_CONNS =~ ^[1-9][0-9]*$ && $HOP_UPSTREAM_PROTO =~ ^h[12]$ ]] ||
		die "LG_HTTP1 must be 0 or 1, LG_CONNS a positive integer, HOP_UPSTREAM_PROTO h1 or h2"
	[[ $HOP_MAX_IDLE =~ ^[1-9][0-9]*$ ]] || die "HOP_MAX_IDLE must be a positive integer"
	! ((LG_HTTP1 && LG_CONNS > 1)) || die "LG_CONNS > 1 is for HTTP/2; with LG_HTTP1=1 load-gen opens up to CONCURRENCY connections"
	[[ $HOP_UPSTREAM_PROTO == h2 || ($HOP_KIND == traefik && -z $HOP_KINDS) ]] ||
		die "HOP_UPSTREAM_PROTO=h1 needs Traefik hops only (a relay has no such setting)"
	[[ $PROBE_TCP_SEQ == [01] ]] || die "PROBE_TCP_SEQ must be 0 or 1"
	if ((PROBE_TCP_SEQ)); then
		[[ $HOP_UPSTREAM_PROTO == h1 ]] ||
			die "PROBE_TCP_SEQ=1 needs HOP_UPSTREAM_PROTO=h1 (fake-upstream counts positions in HTTP/1.1 only)"
		[[ -f $BPF_HEADERS/vmlinux.h && -d $BPF_HEADERS/vendor ]] ||
			die "PROBE_TCP_SEQ=1 needs BPF_HEADERS with vmlinux.h and vendor/ (see README), got '$BPF_HEADERS'"
		command -v clang >/dev/null || die "PROBE_TCP_SEQ=1 needs clang to build the probe"
	fi
	[[ $FU_STREAM_OFFSETS == [01] ]] || die "FU_STREAM_OFFSETS must be 0 or 1"
	[[ $PROBE_BOTH == [01] ]] || die "PROBE_BOTH must be 0 or 1"
	[[ $PROBE_BOTH == 0 || $PROBE_TCP_SEQ == 1 ]] || die "PROBE_BOTH=1 needs PROBE_TCP_SEQ=1"
	[[ $PROBE_BOTH == 0 || $HOPS == 1 ]] || die "PROBE_BOTH=1 needs HOPS=1 (the hop's port is chosen before the probe starts)"
	[[ $FU_STREAM_OFFSETS == 0 || $HOP_UPSTREAM_PROTO == h1 ]] ||
		die "FU_STREAM_OFFSETS=1 needs HOP_UPSTREAM_PROTO=h1 (fake-upstream counts positions in HTTP/1.1 only)"
	[[ $PLAINTEXT == [01] ]] || die "PLAINTEXT must be 0 or 1"
	[[ $PLAINTEXT == 0 || ($HOP_KIND == traefik && -z $HOP_KINDS && $HOP_UPSTREAM_PROTO == h1 && $FU_STREAM_OFFSETS == 1) ]] ||
		die "PLAINTEXT=1 needs Traefik hops only, HOP_UPSTREAM_PROTO=h1 and FU_STREAM_OFFSETS=1"
	[[ -f go.mod && -d cmd/load-gen ]] || die "run from m0-harness/"
	local kind
	for kind in $HOP_KIND $HOP_KINDS; do
		case $kind in traefik | relay) ;; *) die "hop kinds must be traefik or relay, got '$kind'" ;; esac
	done
	AGENT_KIND=none
	if ((!NO_AGENT)); then
		AGENT_BIN=${AGENT_BIN:-${OBI_BIN:-}}
		[[ -x $AGENT_BIN ]] || die "AGENT_BIN must point to an executable obi or beyla binary"
		AGENT_KIND=$(agent_kind "$AGENT_BIN") || die "$AGENT_BIN is neither OBI nor Beyla"
	fi
	if [[ " $HOP_KIND $HOP_KINDS " == *" traefik "* ]]; then
		[[ -x ${TRAEFIK_BIN:-} ]] || die "TRAEFIK_BIN must point to an executable traefik binary"
	fi
	# Runs go to persistent disk, next to the repository (RUN_BASE overrides):
	# /tmp may be a size-limited tmpfs, wiped at reboot, and runs are evidence.
	RUN_BASE=${RUN_BASE:-$(dirname "$(git rev-parse --show-toplevel)")/runs}
	RUN_DIR=${RUN_DIR:-$RUN_BASE/hn-propagation-$(date +%Y%m%dT%H%M%S)}
	mkdir -p "$RUN_DIR/bin"

	[[ $LOAD_CORES =~ ^[0-9]+$ ]] || die "LOAD_CORES must be a whole number of cores, got '$LOAD_CORES'"
	for cmd in fake-upstream load-gen relay cpu-load; do
		go build -o "$RUN_DIR/bin/$cmd" "./cmd/$cmd"
	done
	if ((PROBE_TCP_SEQ)); then
		go build -o "$RUN_DIR/bin/stream-probe" ./cmd/stream-probe
		clang -target bpf -D__TARGET_ARCH_x86 -I"$BPF_HEADERS" -I"$BPF_HEADERS/vendor" -g -O2 \
			-c cmd/stream-probe/bpf/probe.c -o "$RUN_DIR/bin/probe.o"
	fi
	((NO_AGENT)) || cp "$AGENT_BIN" "$RUN_DIR/bin/agent"
	[[ " $HOP_KIND $HOP_KINDS " != *" traefik "* ]] || cp "$TRAEFIK_BIN" "$RUN_DIR/bin/traefik"

	{
		echo "date: $(date -Iseconds)"
		echo "kernel: $(uname -r)"
		echo "go: $(go version)"
		if ((NO_AGENT)); then echo "agent: none"; else
			echo "agent: $AGENT_KIND $(agent_identity "$RUN_DIR/bin/agent")"; fi
		[[ ! -x $RUN_DIR/bin/traefik ]] ||
			echo "traefik: $("$RUN_DIR/bin/traefik" version | awk '/^Version:/ {print $2}')"
		echo "hop kind: $HOP_KIND hop kinds: ${HOP_KINDS:-same}"
		echo "STRIP_HOP=$STRIP_HOP FRESH_HOP=$FRESH_HOP UNINSTRUMENTED_HOPS=${UNINSTRUMENTED_HOPS:-none}" \
			"LG_MASK=$LG_MASK CPU_SAMPLE=$CPU_SAMPLE LOAD_CORES=$LOAD_CORES HOLD_BEFORE_TRAFFIC=$HOLD_BEFORE_TRAFFIC PLAINTEXT=$PLAINTEXT"
		echo "commit: $(git rev-parse HEAD)$([[ -z $(git status --porcelain -- .) ]] || echo ' (dirty)')"
		echo "HOPS=$HOPS REQUESTS=$REQUESTS CONCURRENCY=$CONCURRENCY WARM_REQUESTS=$WARM_REQUESTS STRIP_N=$STRIP_N TAIL=$TAIL" \
			"HOP_KIND=$HOP_KIND BAGGAGE=$BAGGAGE NO_AGENT=$NO_AGENT" \
			"CONTEXT_PROPAGATION=${CONTEXT_PROPAGATION:-agent-default}" \
			"LG_HTTP1=$LG_HTTP1 LG_CONNS=$LG_CONNS HOP_UPSTREAM_PROTO=$HOP_UPSTREAM_PROTO HOP_MAX_IDLE=$HOP_MAX_IDLE BPF_STATS=$BPF_STATS PROBE_TCP_SEQ=$PROBE_TCP_SEQ FU_STREAM_OFFSETS=$FU_STREAM_OFFSETS PROBE_BOTH=$PROBE_BOTH"
		(cd "$RUN_DIR/bin" && sha256sum ./*)
	} >"$RUN_DIR/manifest.txt"

	local env_args=(AGENT_KIND="$AGENT_KIND" HOPS="$HOPS" REQUESTS="$REQUESTS"
		CONCURRENCY="$CONCURRENCY" STRIP_N="$STRIP_N" TAIL="$TAIL"
		HOP_KIND="$HOP_KIND" BAGGAGE="$BAGGAGE" NO_AGENT="$NO_AGENT"
		CONTEXT_PROPAGATION="$CONTEXT_PROPAGATION" HOP_KINDS="$HOP_KINDS" STRIP_HOP="$STRIP_HOP"
		FRESH_HOP="$FRESH_HOP" UNINSTRUMENTED_HOPS="$UNINSTRUMENTED_HOPS" LG_MASK="$LG_MASK"
		CPU_SAMPLE="$CPU_SAMPLE" LOAD_CORES="$LOAD_CORES" WARM_REQUESTS="$WARM_REQUESTS"
		LG_HTTP1="$LG_HTTP1" LG_CONNS="$LG_CONNS" HOP_UPSTREAM_PROTO="$HOP_UPSTREAM_PROTO"
		HOP_MAX_IDLE="$HOP_MAX_IDLE" BPF_STATS="$BPF_STATS" PROBE_TCP_SEQ="$PROBE_TCP_SEQ"
		FU_STREAM_OFFSETS="$FU_STREAM_OFFSETS" PROBE_BOTH="$PROBE_BOTH" HOLD_BEFORE_TRAFFIC="$HOLD_BEFORE_TRAFFIC" PLAINTEXT="$PLAINTEXT")
	if ((NO_AGENT && !PROBE_TCP_SEQ)); then
		echo "built into $RUN_DIR; no agent, phase 2 runs as your user"
		exec env "${env_args[@]}" "$0" --measure "$RUN_DIR"
	fi
	echo "built into $RUN_DIR; phase 2 needs root"
	exec sudo "${env_args[@]}" "$0" --measure "$RUN_DIR"
}

free_port() {
	python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

wait_for() { # wait_for <seconds> <command...>
	local deadline=$((SECONDS + $1)); shift
	until "$@"; do
		((SECONDS < deadline)) || return 1
		sleep 0.2
	done
}

listening() { bash -c "exec 3<>/dev/tcp/127.0.0.1/$1" 2>/dev/null; }

# hop_config <file> <next-url> <strip: 0|1>
hop_config() {
	local file=$1 next=$2 strip=$3
	{
		echo "http:"
		echo "  routers:"
		echo "    all:"
		echo "      rule: PathPrefix(\`/\`)"
		echo "      entryPoints: [web]"
		echo "      service: next"
		((PLAINTEXT)) || echo "      tls: {}"
		((strip)) && echo "      middlewares: [strip]"
		if ((strip)); then
			echo "  middlewares:"
			echo "    strip:"
			echo "      headers:"
			echo "        customRequestHeaders:"
			echo "          traceparent: \"\""
		fi
		echo "  services:"
		echo "    next:"
		echo "      loadBalancer:"
		[[ $HOP_UPSTREAM_PROTO == h1 ]] && echo "        serversTransport: h1"
		echo "        servers:"
		echo "          - url: $next"
		if [[ $HOP_UPSTREAM_PROTO == h1 ]]; then
			# A named transport does not inherit the static one: skip-verify again.
			echo "  serversTransports:"
			echo "    h1:"
			echo "      insecureSkipVerify: true"
			echo "      disableHTTP2: true"
			echo "      maxIdleConnsPerHost: $HOP_MAX_IDLE"
		fi
	} >"$file"
}

# kind_of <k>: hop k's kind, from HOP_KINDS when set, else HOP_KIND.
kind_of() {
	local kinds=($HOP_KINDS)
	if ((${#kinds[@]} >= $1)); then echo "${kinds[$1 - 1]}"; else echo "$HOP_KIND"; fi
}

instrumented() { [[ " $UNINSTRUMENTED_HOPS " != *" $1 "* ]]; }

# cell <name> <hops> <strip-hop: 0 for none>
cell() {
	local name=$1 n=$2 strip_hop=$3
	local dir=$RUN_DIR/$name bin=$RUN_DIR/bin
	mkdir -p "$dir"
	local pids=()

	local fu_port; fu_port=$(free_port)
	"$bin/fake-upstream" -addr "127.0.0.1:$fu_port" -out "$dir/fu.jsonl" "${FU_FLAGS[@]}" 2>"$dir/fu.log" &
	pids+=($!)
	wait_for 10 listening "$fu_port" || die "$name: fake-upstream did not listen"
	local probe="" hop1_port=""
	((PROBE_BOTH)) && hop1_port=$(free_port) # watched before the hop starts
	if ((PROBE_TCP_SEQ)); then
		# Attached before the first connection, so every connection's base is seen.
		probe_args "$dir" "$bin" "$fu_port" "$hop1_port"
		"$bin/stream-probe" "${PROBE_ARGS[@]}" 2>"$dir/probe.log" &
		probe=$!
		wait_for 15 grep -q "stream-probe attached" "$dir/probe.log" || die "$name: stream-probe did not attach"
	fi

	# Build the chain from the far end: hop-n forwards to fake-upstream.
	local next="$SCHEME://127.0.0.1:$fu_port" ports=("$fu_port") hop_ports=() kinds=() k
	for ((k = n; k >= 1; k--)); do
		local port; port=$(free_port)
		((k == 1)) && [[ -n $hop1_port ]] && port=$hop1_port
		local kind; kind=$(kind_of "$k")
		kinds=("$kind" "${kinds[@]}")
		if [[ $kind == relay ]]; then
			local fresh_flags=()
			((k == FRESH_HOP)) && fresh_flags=(-fresh-traceparent -log "$dir/hop-$k-fresh.jsonl")
			((k == strip_hop)) && die "$name: STRIP_HOP $k is a relay; only Traefik hops strip"
			cp "$bin/relay" "$dir/hop-$k"
			"$dir/hop-$k" -addr "127.0.0.1:$port" -next "$next" "${fresh_flags[@]}" >"$dir/hop-$k.log" 2>&1 &
		else
			((k == FRESH_HOP)) && die "$name: FRESH_HOP $k is a Traefik hop; only relays set a fresh traceparent"
			cp "$bin/traefik" "$dir/hop-$k"
			hop_config "$dir/hop-$k.yml" "$next" $((k == strip_hop))
			# The file is read once at start, never watched: a watch needs an inotify
			# instance, and an outside agent beside the bench can use them all up
			# (Traefik then serves 404 to everything; spec 8.28.3).
			local entry_tls=(--entrypoints.web.http.tls=true)
			((PLAINTEXT)) && entry_tls=()
			"$dir/hop-$k" --entrypoints.web.address="127.0.0.1:$port" "${entry_tls[@]}" \
				--providers.file.filename="$dir/hop-$k.yml" --providers.file.watch=false --serversTransport.insecureSkipVerify=true \
				--log.level=ERROR >"$dir/hop-$k.log" 2>&1 &
		fi
		pids+=($!)
		wait_for 15 listening "$port" || die "$name: hop-$k did not listen"
		instrumented "$k" && ports+=("$port")
		hop_ports=("$port" "${hop_ports[@]}")
		next="$SCHEME://127.0.0.1:$port"
	done
	local entry=$next
	local uninstrumented_json; uninstrumented_json=$(printf '%s,' $UNINSTRUMENTED_HOPS)
	printf '{"hops": %d, "strip_hop": %d, "fake_upstream_port": %d, "hop_ports": [%s], "hop_kind": "%s", "hop_kinds": [%s], "fresh_hop": %d, "uninstrumented_hops": [%s], "lg_mask": %d, "baggage": %d, "agent": "%s", "context_propagation": "%s", "lg_http1": %d, "lg_conns": %d, "hop_upstream_proto": "%s", "hop_max_idle": %d, "bpf_stats": %d, "probe_tcp_seq": %d, "fu_stream_offsets": %d, "plaintext": %d}\n' \
		"$n" "$strip_hop" "$fu_port" "$(IFS=,; echo "${hop_ports[*]}")" "$HOP_KIND" \
		"$(printf '"%s",' "${kinds[@]}" | sed 's/,$//')" "$FRESH_HOP" "${uninstrumented_json%,}" "$LG_MASK" \
		"$BAGGAGE" "$AGENT_KIND" "${CONTEXT_PROPAGATION:-agent-default}" \
		"$LG_HTTP1" "$LG_CONNS" "$HOP_UPSTREAM_PROTO" "$HOP_MAX_IDLE" "$BPF_STATS" "$PROBE_TCP_SEQ" "$FU_STREAM_OFFSETS" "$PLAINTEXT" >"$dir/cell.json"
	local first_instrumented=1
	while ! instrumented "$first_instrumented" && ((first_instrumented <= n)); do
		first_instrumented=$((first_instrumented + 1))
	done

	local lg_flags=(-truth-in-path)
	((BAGGAGE)) && lg_flags+=(-baggage)
	((LG_HTTP1)) && lg_flags+=(-http1)
	((LG_CONNS > 1)) && lg_flags+=(-conns "$LG_CONNS")

	local agent=""
	if ((!NO_AGENT)); then
		local prefix; prefix=$(agent_env_prefix "$AGENT_KIND") || die "unknown AGENT_KIND '$AGENT_KIND'"
		local agent_env=("${prefix}_OPEN_PORT=$(IFS=,; echo "${ports[*]}")"
			"${prefix}_TRACE_PRINTER=json" "${prefix}_LOG_LEVEL=info")
		[[ -z $CONTEXT_PROPAGATION ]] ||
			agent_env+=("${prefix}_BPF_CONTEXT_PROPAGATION=$CONTEXT_PROPAGATION")
		env "${agent_env[@]}" "$bin/agent" >"$dir/agent.out" 2>"$dir/agent.log" &
		agent=$!
	fi

	((HOLD_BEFORE_TRAFFIC == 0)) || { echo "$name: holding ${HOLD_BEFORE_TRAFFIC}s before traffic"; sleep "$HOLD_BEFORE_TRAFFIC"; }
	# Warm-up through the whole chain until both ends print server spans.
	local ready=0 i
	for i in $(seq 1 40); do
		"$bin/load-gen" -target "$entry" -out "$dir/warmup-$i.jsonl" "${lg_flags[@]}" \
			-requests 20 -concurrency 1 2>>"$dir/warmup.log" || true
		# Every warm-up request must have succeeded: a proxy still loading its
		# routes answers 404, and without an agent nothing else would catch it.
		if grep -q '"error"' "$dir/warmup-$i.jsonl"; then sleep 1; continue; fi
		if ((NO_AGENT)); then ready=1; break; fi
		# One grep on the file, no pipe: under pipefail, "grep | grep -q" fails
		# once the output outgrows the pipe buffer (grep -q exits on the first
		# match and the writer gets SIGPIPE). Span fields never occur in log lines.
		if { ((first_instrumented > n)) || grep -q "\"serverAddr\":\"hop-$first_instrumented\"" "$dir/agent.out"; } &&
			grep -q "\"hostPort\":\"$fu_port\"" "$dir/agent.out"; then
			ready=1; break
		fi
		sleep 1
	done
	((ready)) || { kill $agent "${pids[@]}" 2>/dev/null; die "$name: not ready: warm-up failing, or the agent printed no span at both ends"; }

	local measured_flags=("${lg_flags[@]}")
	((LG_MASK)) && measured_flags+=(-mask)
	local samplers=()
	if ((LOAD_CORES)); then
		"$bin/cpu-load" -workers "$LOAD_CORES" 2>"$dir/cpu-load.log" &
		samplers+=($!)
		sleep 1 # the load is in place before the first measured request
	fi
	if ((CPU_SAMPLE)); then
		LC_ALL=C S_TIME_FORMAT=ISO mpstat -P ALL 1 >"$dir/cpu-cores.txt" 2>&1 &
		samplers+=($!)
		LC_ALL=C pidstat -u -h 1 >"$dir/cpu-procs.txt" 2>&1 &
		samplers+=($!)
	fi
	local lg_exit=0 stats_was=""
	if ((BPF_STATS)); then
		stats_was=$(cat /proc/sys/kernel/bpf_stats_enabled)
		echo 1 >/proc/sys/kernel/bpf_stats_enabled
		bpftool -j prog show >"$dir/bpf-before.json"
	fi
	# The measured run starts with WARM_REQUESTS at the measured concurrency, through
	# the same client, to their own log: without it every request held in the first
	# ~100 ms was load-gen opening its connections, not the chain's steady state.
	# Excluded from scoring like any warm-up (warmup-*.jsonl).
	"$bin/load-gen" -target "$entry" -out "$dir/lg.jsonl" "${measured_flags[@]}" \
		-warmup "$WARM_REQUESTS" -warmup-out "$dir/warmup-inproc.jsonl" \
		-requests "$REQUESTS" -concurrency "$CONCURRENCY" 2>"$dir/lg.log" || lg_exit=$?
	if ((BPF_STATS)); then
		bpftool -j prog show >"$dir/bpf-after.json"
		echo "$stats_was" >/proc/sys/kernel/bpf_stats_enabled
	fi
	"$bin/load-gen" -target "$entry" -out "$dir/tail.jsonl" "${measured_flags[@]}" \
		-requests "$TAIL" -concurrency 1 2>"$dir/tail.log" || true
	((${#samplers[@]})) && { kill "${samplers[@]}" 2>/dev/null; wait "${samplers[@]}" 2>/dev/null || true; }
	sleep 3

	if [[ -n $agent ]]; then kill -TERM "$agent"; wait "$agent" || true; fi
	kill "${pids[@]}" 2>/dev/null; wait "${pids[@]}" 2>/dev/null || true
	# The probe stops last: it sees the connections close, then writes its last drop count.
	if [[ -n $probe ]]; then
		kill -INT "$probe"
		wait "$probe" || true
		decode_args "$dir" "$fu_port" "$hop1_port"
		"$bin/stream-probe" "${DECODE_ARGS[@]}" 2>>"$dir/probe.log" || die "$name: could not decode the probe's journal"
	fi
	echo "$name: hops=$n kind=$HOP_KIND strip_hop=$strip_hop baggage=$BAGGAGE agent=$AGENT_KIND" \
		"propagation=${CONTEXT_PROPAGATION:-agent-default}" \
		"requests=$REQUESTS c=$CONCURRENCY load=$LOAD_CORES http1=$LG_HTTP1 conns=$LG_CONNS upstream=$HOP_UPSTREAM_PROTO max_idle=$HOP_MAX_IDLE" \
		"probe_tcp_seq=$PROBE_TCP_SEQ fu_stream_offsets=$FU_STREAM_OFFSETS load-gen exit=$lg_exit" |
		tee -a "$RUN_DIR/cells.txt"
}

measure() {
	RUN_DIR=$1
	((NO_AGENT && !PROBE_TCP_SEQ)) || [[ $(id -u) -eq 0 ]] || die "phase 2 must run as root"
	local n
	for n in $HOPS; do
		cell "n$n" "$n" "$STRIP_HOP"
		if [[ -n $STRIP_N && $n == "$STRIP_N" && $HOP_KIND == traefik ]]; then
			cell "n$n-strip" "$n" 2
		fi
	done
	((NO_AGENT && !PROBE_TCP_SEQ)) || chown -R "${SUDO_UID:-0}:${SUDO_GID:-0}" "$RUN_DIR"
	echo
	echo "analyse (as your user, from the repo root):"
	echo "  .venv/bin/python m0-harness/hn_analyze.py $RUN_DIR"
}

# Sourced (tests): define the functions only.
[[ ${BASH_SOURCE[0]} == "$0" ]] || return 0

if [[ ${1:-} == --measure ]]; then
	measure "$2"
else
	build
fi
