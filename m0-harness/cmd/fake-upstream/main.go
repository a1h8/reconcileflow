// fake-upstream is the M0 harness's controlled-latency HTTP/2 server
// (docs/target/ground-truth-eval-plane-v3.md §8/§9, profile C).
//
// It serves over TLS (self-signed, generated at startup — lab only, never
// deploy this cert) so the stdlib's HTTP/2 upgrade kicks in without any
// external dependency. It captures, per request, the fallback-tier
// connection_instance (5-tuple + connection_start + generation) and the
// per-connection stream sequence number, and logs them alongside whatever
// trace_id the client sent — that log is fake-upstream's half of the GT2
// join; load-gen writes the other half.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log"
	"math"
	mrand "math/rand"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"reconcileflow/m0-harness/internal/labtls"
	"reconcileflow/m0-harness/internal/oracle"
)

type connKey int

const connKeyCtx connKey = 0

type connState struct {
	fiveTuple  string
	startNS    int64
	generation int
	streamSeq  atomic.Int64
	stream     *streamConn // set with -stream-offsets only
}

// requestOffset gives the raw stream position of the k-th request on this
// connection, when -stream-offsets counts it (offsets.go).
func (cs *connState) requestOffset(k int) (int64, bool) {
	if cs.stream == nil {
		return 0, false
	}
	return cs.stream.requestOffset(k)
}

// connContext tags each connection with its identity, and its stream
// counter when there is one.
func connContext(ctx context.Context, c net.Conn) context.Context {
	ft := c.RemoteAddr().String() + "-" + c.LocalAddr().String()
	gen := nextGeneration(ft)
	cs := &connState{fiveTuple: ft, startNS: time.Now().UnixNano(), generation: gen}
	cs.stream, _ = c.(*streamConn)
	connCounter.Add(1)
	return context.WithValue(ctx, connKeyCtx, cs)
}

var (
	connCounter     atomic.Int64
	seenFiveTupleMu sync.Mutex
	seenFiveTuple   = map[string]int{} // fiveTuple -> next generation
)

// nextGeneration is synchronized: ConnContext runs in each connection's own
// serve() goroutine in net/http, concurrently across connections — unlike a
// plain map access, this must not race.
func nextGeneration(fiveTuple string) int {
	seenFiveTupleMu.Lock()
	defer seenFiveTupleMu.Unlock()
	gen := seenFiveTuple[fiveTuple]
	seenFiveTuple[fiveTuple] = gen + 1
	return gen
}

func main() {
	addr := flag.String("addr", ":8443", "listen address")
	outPath := flag.String("out", "fake-upstream.jsonl", "ground-truth JSONL output path")
	streamOffsets := flag.Bool("stream-offsets", false, "log each request's position in the client's raw TCP stream "+
		"(stream_offset; TLS 1.3 and HTTP/1.1 only), the truth for stream-probe (4c)")
	plaintext := flag.Bool("plaintext", false, "with -stream-offsets: HTTP/1.1 in clear, no TLS; positions in the "+
		"plaintext stream (spec 8.28.3, for tools that cannot read TLS)")
	flag.Parse()
	if *plaintext && !*streamOffsets {
		log.Fatal("-plaintext needs -stream-offsets")
	}

	w, err := oracle.NewWriter(*outPath)
	if err != nil {
		log.Fatalf("open output: %v", err)
	}
	defer w.Close()

	cert, err := selfSignedCert()
	if err != nil {
		log.Fatalf("self-signed cert: %v", err)
	}

	srv := &http.Server{
		Addr:        *addr,
		TLSConfig:   &tls.Config{Certificates: []tls.Certificate{cert}},
		ConnContext: connContext,
		Handler: http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			arrival := time.Now().UnixNano()
			cs, _ := r.Context().Value(connKeyCtx).(*connState)
			streamID := int(cs.streamSeq.Add(1))
			var streamOffset *int64
			if off, ok := cs.requestOffset(streamID); ok && r.ContentLength == 0 && len(r.TransferEncoding) == 0 {
				streamOffset = &off // a body would shift the next request's start: no position then
			}
			ci := oracle.ConnectionInstance{
				FiveTuple:         cs.fiveTuple,
				ConnectionStartNS: cs.startNS,
				Generation:        cs.generation,
			}

			traceID, control := parseTraceparent(r.Header.Get("traceparent")), r.Header.Get("X-Witness-Control")

			injectLatencyProfileC()

			// A second correlation signal alongside duration (README "how to improve
			// the signal"): duration alone doesn't discriminate at scale (~700-wide
			// candidate pools, Hungarian assignment showed it's an information
			// problem, not a ranking one). Response size is orthogonal to timing —
			// varied here the way real payloads naturally vary by resource/request,
			// not encoded from trace_id (that would make the correlator's job
			// artificial, not a legitimate content-based signal).
			body := randomBody()

			if err := w.Write(oracle.Record{
				SchemaVersion: 2, IdentityKind: "local_ordinal", Protocol: r.Proto, StatusCode: http.StatusOK,
				Side:         "fake-upstream",
				ConnKey:      ci.Key(),
				StreamID:     streamID,
				TraceID:      traceID,
				TimestampNS:  time.Now().UnixNano(),
				ArrivalNS:    arrival,
				Control:      control,
				ResponseSize: int64(len(body)),
				Baggage:      r.Header.Get("baggage"),
				Path:         r.URL.Path,
				StreamOffset: streamOffset,
			}); err != nil {
				log.Fatalf("write oracle record: %v", err)
			}

			rw.WriteHeader(http.StatusOK)
			rw.Write(body)
		}),
	}

	if *streamOffsets {
		ln, err := net.Listen("tcp", *addr)
		if err != nil {
			log.Fatalf("listen: %v", err)
		}
		if *plaintext {
			log.Printf("fake-upstream listening on %s (HTTP/1.1 in clear, stream offsets)", *addr)
			log.Fatal(srv.Serve(offsetListener(ln, nil)))
		}
		log.Printf("fake-upstream listening on %s (HTTP/1.1 over TLS 1.3, stream offsets)", *addr)
		log.Fatal(srv.Serve(offsetListener(ln, offsetsTLSConfig(cert))))
	}
	log.Printf("fake-upstream listening on %s (HTTP/2 over self-signed TLS)", *addr)
	log.Fatal(srv.ListenAndServeTLS("", ""))
}

// randomBody varies response size independent of trace_id — a content-based
// correlation signal orthogonal to duration, the way real payloads vary by
// resource/request rather than being encoded for correlation purposes.
// Uniform, not trace_id-derived: a correlator reading this couldn't
// reconstruct trace_id from it even if it wanted to.
func randomBody() []byte {
	n := 50 + mrand.Intn(4951) // uniform [50, 5000] bytes
	b := make([]byte, n)
	mrand.Read(b)
	return b
}

// injectLatencyProfileC approximates docs/target/ground-truth-eval-plane-v3.md §9
// profile C: p50 40ms · p95 300ms · p99 850ms · occasional multi-second stalls.
// Lognormal(mu=-3.219, sigma=1.225) gives p50=40ms, p95=300ms, p99≈690ms — close
// but not exactly calibrated to 850ms; a 0.5% heavy-stall overlay covers the
// "several seconds" tail. Treat this as a first approximation to refine against
// real fake-upstream measurements, not a certified profile-C generator.
func injectLatencyProfileC() {
	const mu, sigma = -3.219, 1.225
	base := math.Exp(mu + sigma*mrand.NormFloat64())
	if mrand.Float64() < 0.005 {
		base += 1.0 + mrand.Float64()*4.0
	}
	time.Sleep(time.Duration(base * float64(time.Second)))
}

func parseTraceparent(h string) string {
	// W3C traceparent: "version-traceid-parentid-flags"
	parts := strings.Split(h, "-")
	if len(parts) != 4 {
		return ""
	}
	return parts[1]
}

func selfSignedCert() (tls.Certificate, error) {
	return labtls.SelfSigned("fake-upstream.m0-harness.local")
}
