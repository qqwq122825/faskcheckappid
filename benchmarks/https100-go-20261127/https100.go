// https100 measures the local Go HTTPS stack with an exact fan-out of workers.
// The client and TLS server intentionally share one process, so process CPU time
// includes both ends of each HTTPS exchange.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type cpuUsage struct {
	UserSeconds   float64 `json:"user_seconds"`
	SystemSeconds float64 `json:"system_seconds"`
}

func (u cpuUsage) total() float64 { return u.UserSeconds + u.SystemSeconds }

func readCPU() (cpuUsage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return cpuUsage{}, err
	}
	return cpuUsage{
		UserSeconds:   float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6,
		SystemSeconds: float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6,
	}, nil
}

type sample struct {
	Requests               int     `json:"requests"`
	Successes              int64   `json:"successes"`
	Failures               int64   `json:"failures"`
	FreshTCPConnections    int64   `json:"fresh_tcp_connections"`
	WallSeconds            float64 `json:"wall_seconds"`
	UserCPUSeconds         float64 `json:"user_cpu_seconds"`
	SystemCPUSeconds       float64 `json:"system_cpu_seconds"`
	TotalCPUSeconds        float64 `json:"total_cpu_seconds"`
	CPUSecondsPerRequest   float64 `json:"cpu_seconds_per_request"`
	AverageCoresUsed       float64 `json:"average_cores_used"`
	HostCPUCapacityPercent float64 `json:"host_cpu_capacity_percent"`
	RequestsPerSecond      float64 `json:"requests_per_second"`
	LatencyP50Milliseconds float64 `json:"latency_p50_ms"`
	LatencyP95Milliseconds float64 `json:"latency_p95_ms"`
	LatencyP99Milliseconds float64 `json:"latency_p99_ms"`
	LatencyMaxMilliseconds float64 `json:"latency_max_ms"`
}

type output struct {
	Benchmark         string   `json:"benchmark"`
	Timestamp         string   `json:"timestamp"`
	GoVersion         string   `json:"go_version"`
	GOOS              string   `json:"goos"`
	GOARCH            string   `json:"goarch"`
	LogicalCPUs       int      `json:"logical_cpus"`
	GOMAXPROCS        int      `json:"gomaxprocs"`
	Concurrency       int      `json:"concurrency"`
	RequestsPerWorker int      `json:"requests_per_worker"`
	RequestsPerSample int      `json:"requests_per_sample"`
	Repeats           int      `json:"repeats"`
	TLSVersion        string   `json:"tls_version"`
	HTTPProtocol      string   `json:"http_protocol"`
	KeepAlive         bool     `json:"keep_alive"`
	RequestBytes      int      `json:"request_bytes"`
	ResponseBytes     int      `json:"response_bytes"`
	ProcessScope      string   `json:"process_cpu_scope"`
	Samples           []sample `json:"samples"`
	Median            sample   `json:"median_by_total_cpu_seconds"`
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted)-1)*p + 0.5)
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func runSample(client *http.Client, dialCount *atomic.Int64, target string, concurrency, requestsPerWorker, requestBytes, logicalCPUs int) (sample, error) {
	total := concurrency * requestsPerWorker
	latencies := make([]time.Duration, total)
	payload := bytes.Repeat([]byte("x"), requestBytes)
	startGate := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	var successes int64
	var failures int64
	var firstErr atomic.Value
	ready.Add(concurrency)
	done.Add(concurrency)

	for worker := 0; worker < concurrency; worker++ {
		go func(worker int) {
			defer done.Done()
			ready.Done()
			<-startGate
			for request := 0; request < requestsPerWorker; request++ {
				index := worker*requestsPerWorker + request
				started := time.Now()
				req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(payload))
				if err == nil {
					req.Header.Set("Content-Type", "application/octet-stream")
					var response *http.Response
					response, err = client.Do(req)
					if err == nil {
						if response.TLS == nil || response.TLS.Version != tls.VersionTLS13 {
							err = fmt.Errorf("connection did not negotiate TLS 1.3")
						}
						if err == nil && response.ProtoMajor != 1 {
							err = fmt.Errorf("connection did not negotiate HTTP/1.1: %s", response.Proto)
						}
						_, copyErr := io.Copy(io.Discard, response.Body)
						if err == nil {
							err = copyErr
						}
						closeErr := response.Body.Close()
						if err == nil {
							err = closeErr
						}
						if err == nil && response.StatusCode != http.StatusOK {
							err = fmt.Errorf("unexpected HTTP status %s", response.Status)
						}
					}
				}
				latencies[index] = time.Since(started)
				if err != nil {
					atomic.AddInt64(&failures, 1)
					if firstErr.Load() == nil {
						firstErr.Store(err.Error())
					}
				} else {
					atomic.AddInt64(&successes, 1)
				}
			}
		}(worker)
	}

	ready.Wait()
	dialsBefore := dialCount.Load()
	before, err := readCPU()
	if err != nil {
		return sample{}, err
	}
	started := time.Now()
	close(startGate)
	done.Wait()
	wall := time.Since(started).Seconds()
	after, err := readCPU()
	if err != nil {
		return sample{}, err
	}
	if value := firstErr.Load(); value != nil {
		return sample{}, fmt.Errorf("HTTPS request failed: %s", value.(string))
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	userCPU := after.UserSeconds - before.UserSeconds
	systemCPU := after.SystemSeconds - before.SystemSeconds
	totalCPU := userCPU + systemCPU
	return sample{
		Requests:               total,
		Successes:              successes,
		Failures:               failures,
		FreshTCPConnections:    dialCount.Load() - dialsBefore,
		WallSeconds:            wall,
		UserCPUSeconds:         userCPU,
		SystemCPUSeconds:       systemCPU,
		TotalCPUSeconds:        totalCPU,
		CPUSecondsPerRequest:   totalCPU / float64(total),
		AverageCoresUsed:       totalCPU / wall,
		HostCPUCapacityPercent: totalCPU / wall / float64(logicalCPUs) * 100,
		RequestsPerSecond:      float64(total) / wall,
		LatencyP50Milliseconds: float64(percentile(latencies, 0.50)) / float64(time.Millisecond),
		LatencyP95Milliseconds: float64(percentile(latencies, 0.95)) / float64(time.Millisecond),
		LatencyP99Milliseconds: float64(percentile(latencies, 0.99)) / float64(time.Millisecond),
		LatencyMaxMilliseconds: float64(latencies[len(latencies)-1]) / float64(time.Millisecond),
	}, nil
}

func main() {
	concurrency := flag.Int("concurrency", 100, "simultaneous HTTPS workers")
	requestsPerWorker := flag.Int("requests-per-worker", 1, "HTTPS requests made by each worker")
	repeats := flag.Int("repeats", 7, "measured samples")
	requestBytes := flag.Int("request-bytes", 5*1024, "POST body bytes")
	responseBytes := flag.Int("response-bytes", 5*1024, "response body bytes")
	flag.Parse()
	if *concurrency < 1 || *requestsPerWorker < 1 || *repeats < 1 || *requestBytes < 0 || *responseBytes < 0 {
		fmt.Fprintln(os.Stderr, "all counts must be positive; payload sizes may be zero")
		os.Exit(2)
	}

	responseBody := bytes.Repeat([]byte("y"), *responseBytes)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = r.Body.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(responseBody)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(responseBody)
	}))
	server.EnableHTTP2 = false
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()

	var dialCount atomic.Int64
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: -1}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			dialCount.Add(1)
			return dialer.DialContext(ctx, network, address)
		},
		ForceAttemptHTTP2:     false,
		DisableKeepAlives:     true,
		DisableCompression:    true,
		MaxConnsPerHost:       *concurrency,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true, // Local ephemeral httptest certificate only.
			MinVersion:         tls.VersionTLS13,
			MaxVersion:         tls.VersionTLS13,
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}

	logicalCPUs := runtime.NumCPU()
	samples := make([]sample, 0, *repeats)
	for repeat := 0; repeat < *repeats; repeat++ {
		measured, err := runSample(client, &dialCount, server.URL, *concurrency, *requestsPerWorker, *requestBytes, logicalCPUs)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		samples = append(samples, measured)
	}

	byCPU := append([]sample(nil), samples...)
	sort.Slice(byCPU, func(i, j int) bool { return byCPU[i].TotalCPUSeconds < byCPU[j].TotalCPUSeconds })
	result := output{
		Benchmark:         "100 concurrent local HTTPS requests with fresh TLS connections",
		Timestamp:         time.Now().Format(time.RFC3339Nano),
		GoVersion:         runtime.Version(),
		GOOS:              runtime.GOOS,
		GOARCH:            runtime.GOARCH,
		LogicalCPUs:       logicalCPUs,
		GOMAXPROCS:        runtime.GOMAXPROCS(0),
		Concurrency:       *concurrency,
		RequestsPerWorker: *requestsPerWorker,
		RequestsPerSample: *concurrency * *requestsPerWorker,
		Repeats:           *repeats,
		TLSVersion:        "TLS 1.3 only",
		HTTPProtocol:      "HTTP/1.1",
		KeepAlive:         false,
		RequestBytes:      *requestBytes,
		ResponseBytes:     *responseBytes,
		ProcessScope:      "single Go process: client + local TLS server",
		Samples:           samples,
		Median:            byCPU[len(byCPU)/2],
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
