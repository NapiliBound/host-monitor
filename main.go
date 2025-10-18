package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	ping "github.com/go-ping/ping"
)

type HostSample struct {
	Timestamp int64   `json:"timestamp"`
	LatencyMs float64 `json:"latency_ms"` // -1 for lost
}

type HostMetrics struct {
	Host        string       `json:"host"`
	Up          bool         `json:"up"`
	AvgLatency  float64      `json:"avg_latency_ms"`
	MinLatency  float64      `json:"min_latency_ms"`
	MaxLatency  float64      `json:"max_latency_ms"`
	PacketLoss  float64      `json:"packet_loss_percent"`
	Samples     []HostSample `json:"samples"`
	LastSeen    int64        `json:"last_seen_unix"`
	TotalSent   int         `json:"total_sent"`
	TotalLoss   int         `json:"total_lost"`
	Consecutive int         `json:"consecutive_lost"`
}

type hostProbe struct {
	host       string
	interval   time.Duration
	timeout    time.Duration
	historyLen int
	privileged bool

	mu         sync.RWMutex
	samples    []HostSample
	totalSent  int
	totalLost  int
	consecLost int
	minLatency float64
	maxLatency float64
}

func newHostProbe(host string, interval, timeout time.Duration, historyLen int, privileged bool) *hostProbe {
	return &hostProbe{
		host:       host,
		interval:   interval,
		timeout:    timeout,
		historyLen: historyLen,
		privileged: privileged,
		minLatency: 1e9,
		maxLatency: -1,
	}
}

func (hp *hostProbe) run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(hp.interval)
	defer ticker.Stop()

	probe := func() {
		hp.mu.Lock()
		hp.totalSent++
		hp.mu.Unlock()

		pinger, err := ping.NewPinger(hp.host)
		if err != nil {
			log.Printf("ERROR creating pinger for %s: %v", hp.host, err)
			hp.recordSample(-1)
			return
		}
		// Use one packet per probe, short timeout
		pinger.Count = 1
		pinger.Timeout = hp.timeout
		// Privileged if allowed (raw ICMP) else can try unprivileged (UDP)
		pinger.SetPrivileged(hp.privileged)

		err = pinger.Run() // blocks until finished
		if err != nil {
			// treat as loss
			log.Printf("ping %s error: %v", hp.host, err)
			hp.recordSample(-1)
			return
		}
		stats := pinger.Statistics()
		// If packetsRecv == 0, mark lost
		if stats.PacketsRecv == 0 {
			hp.recordSample(-1)
			return
		}
		latMs := float64(stats.AvgRtt.Microseconds()) / 1000.0
		hp.recordSample(latMs)
	}

	// initial immediate probe
	probe()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			probe()
		}
	}
}

func (hp *hostProbe) recordSample(latMs float64) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	ts := time.Now().Unix()
	if latMs < 0 {
		hp.totalLost++
		hp.consecLost++
	} else {
		hp.consecLost = 0
		if latMs < hp.minLatency {
			hp.minLatency = latMs
		}
		if latMs > hp.maxLatency {
			hp.maxLatency = latMs
		}
	}
	hp.samples = append(hp.samples, HostSample{Timestamp: ts, LatencyMs: latMs})
	// trim history
	if len(hp.samples) > hp.historyLen {
		hp.samples = hp.samples[len(hp.samples)-hp.historyLen:]
	}
}

func (hp *hostProbe) snapshot() HostMetrics {
	hp.mu.RLock()
	defer hp.mu.RUnlock()

	total := hp.totalSent
	lost := hp.totalLost
	var sum float64
	var count int
	min := hp.minLatency
	max := hp.maxLatency
	lastSeen := int64(0)
	for i := len(hp.samples) - 1; i >= 0; i-- {
		s := hp.samples[i]
		if s.LatencyMs >= 0 {
			if lastSeen == 0 {
				lastSeen = s.Timestamp
			}
			sum += s.LatencyMs
			count++
		}
	}
	avg := 0.0
	if count > 0 {
		avg = sum / float64(count)
	} else {
		min = 0
		max = 0
	}
	pl := 0.0
	if total > 0 {
		pl = float64(lost) / float64(total) * 100.0
	}
	up := true
	// simple heuristic: host is down if last N are lost (consecutive) or packet loss high
	if hp.consecLost >= 3 || (pl > 50 && total >= 5) {
		up = false
	}

	return HostMetrics{
		Host:        hp.host,
		Up:          up,
		AvgLatency:  avg,
		MinLatency:  min,
		MaxLatency:  max,
		PacketLoss:  pl,
		Samples:     hp.samples,
		LastSeen:    lastSeen,
		TotalSent:   total,
		TotalLoss:   lost,
		Consecutive: hp.consecLost,
	}
}

type server struct {
	probes    map[string]*hostProbe
	mu        sync.RWMutex
	sseConns  map[chan []byte]struct{}
	sseMu     sync.Mutex
	updateInt time.Duration
}

func newServer(updateInt time.Duration) *server {
	return &server{
		probes:    make(map[string]*hostProbe),
		sseConns:  make(map[chan []byte]struct{}),
		updateInt: updateInt,
	}
}

func (s *server) addProbe(hp *hostProbe) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.probes[hp.host] = hp
}

func (s *server) metricsSnapshot() []HostMetrics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]HostMetrics, 0, len(s.probes))
	for _, p := range s.probes {
		out = append(out, p.snapshot())
	}
	return out
}

func (s *server) apiMetricsHandler(w http.ResponseWriter, r *http.Request) {
	enc := json.NewEncoder(w)
	w.Header().Set("Content-Type", "application/json")
	enc.Encode(s.metricsSnapshot())
}

func (s *server) sseHandler(w http.ResponseWriter, r *http.Request) {
	// SSE endpoint
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan []byte, 10)
	s.sseMu.Lock()
	s.sseConns[ch] = struct{}{}
	s.sseMu.Unlock()

	// send initial snapshot
	initial, _ := json.Marshal(s.metricsSnapshot())
	fmt.Fprintf(w, "data: %s\n\n", initial)
	flusher.Flush()

	notify := w.(http.CloseNotifier).CloseNotify()

	for {
		select {
		case <-notify:
			s.sseMu.Lock()
			delete(s.sseConns, ch)
			s.sseMu.Unlock()
			return
		case msg := <-ch:
			fmt.Fprintf(w, "data: %s\n\n", msg)
			flusher.Flush()
		}
	}
}

func (s *server) broadcaster(ctx context.Context) {
	ticker := time.NewTicker(s.updateInt)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := s.metricsSnapshot()
			js, err := json.Marshal(snapshot)
			if err != nil {
				log.Printf("marshal: %v", err)
				continue
			}
			s.sseMu.Lock()
			for ch := range s.sseConns {
				// non-blocking send
				select {
				case ch <- js:
				default:
				}
			}
			s.sseMu.Unlock()
		}
	}
}

func main() {
	var hostsArg string
	var port int
	var intervalSec int
	var timeoutSec int
	var history int
	var privileged bool
	var webDir string
	var updateInterval int

	flag.StringVar(&hostsArg, "hosts", "8.8.8.8,1.1.1.1", "Comma-separated list of hostnames or IPs to probe")
	flag.IntVar(&port, "port", 8080, "Port for web UI")
	flag.IntVar(&intervalSec, "interval", 5, "Probe interval in seconds (per host)")
	flag.IntVar(&timeoutSec, "timeout", 2, "Probe timeout in seconds")
	flag.IntVar(&history, "history", 120, "How many samples to keep per host")
	flag.BoolVar(&privileged, "privileged", false, "Use privileged (raw ICMP) mode. If false, uses unprivileged mode if supported")
	flag.StringVar(&webDir, "webdir", "./static", "Directory to serve static web UI from")
	flag.IntVar(&updateInterval, "update-interval", 2, "How often (s) server broadcasts updates to clients")
	flag.Parse()

	hosts := []string{}
	for _, h := range strings.Split(hostsArg, ",") {
		h = strings.TrimSpace(h)
		if h != "" {
			hosts = append(hosts, h)
		}
	}
	if len(hosts) == 0 {
		log.Fatal("no hosts provided")
	}

	interval := time.Duration(intervalSec) * time.Second
	timeout := time.Duration(timeoutSec) * time.Second

	srv := newServer(time.Duration(updateInterval) * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	for _, h := range hosts {
		hp := newHostProbe(h, interval, timeout, history, privileged)
		srv.addProbe(hp)
		wg.Add(1)
		go hp.run(ctx, &wg)
	}

	// start broadcaster
	go srv.broadcaster(ctx)

	// HTTP handlers
	http.Handle("/", http.FileServer(http.Dir(webDir)))
	http.HandleFunc("/api/metrics", srv.apiMetricsHandler)
	http.HandleFunc("/events", srv.sseHandler)

	addr := fmt.Sprintf(":%d", port)
	server := &http.Server{
		Addr: addr,
	}

	go func() {
		log.Printf("starting web server on %s (serving %s)", addr, webDir)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ListenAndServe: %v", err)
		}
	}()

	// graceful shutdown on SIGINT/SIGTERM
	stop := make(chan struct{})
	go func() {
		// wait for user interrupt
		c := make(chan struct{})
		<-c
		_ = c
		stop <- struct{}{}
	}()

	// block until process killed; for the demo we just wait forever
	select {}
	// unreachable in current design, but kept for completeness:
	cancel()
	wg.Wait()
	_ = server
}
