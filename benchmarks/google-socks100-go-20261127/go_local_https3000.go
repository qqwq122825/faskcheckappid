package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type cpuUsage struct{ user, system float64 }

func readCPU() (cpuUsage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return cpuUsage{}, err
	}
	return cpuUsage{
		user:   float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6,
		system: float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6,
	}, nil
}

type endpointStat struct {
	Index     int `json:"index"`
	Requests  int `json:"requests"`
	Successes int `json:"successes"`
	Failures  int `json:"failures"`
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	index := int(float64(len(sorted)-1)*fraction + 0.5)
	return sorted[index]
}

func main() {
	urlsFile := flag.String("urls-file", "", "JSON file emitted by local_https_servers")
	concurrency := flag.Int("concurrency", 3000, "simultaneous HTTPS requests")
	timeout := flag.Duration("timeout", 30*time.Second, "per-request timeout")
	payloadBytes := flag.Int("payload-bytes", 5120, "POST body bytes")
	flag.Parse()
	if *urlsFile == "" || *concurrency < 1 || *payloadBytes < 0 {
		fmt.Fprintln(os.Stderr, "invalid arguments")
		os.Exit(2)
	}
	var serverInfo struct {
		URLs []string `json:"urls"`
	}
	encoded, err := os.ReadFile(*urlsFile)
	if err != nil || json.Unmarshal(encoded, &serverInfo) != nil || len(serverInfo.URLs) == 0 {
		fmt.Fprintln(os.Stderr, "could not read server URL file")
		os.Exit(2)
	}

	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: *timeout, KeepAlive: -1}).DialContext,
		ForceAttemptHTTP2:     false,
		DisableKeepAlives:     true,
		DisableCompression:    true,
		MaxConnsPerHost:       *concurrency,
		TLSHandshakeTimeout:   *timeout,
		ResponseHeaderTimeout: *timeout,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS13,
			MaxVersion:         tls.VersionTLS13,
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: *timeout}
	payload := bytes.Repeat([]byte("x"), *payloadBytes)
	latencies := make([]time.Duration, *concurrency)
	statusCodes := make([]int, *concurrency)
	failures := make([]string, *concurrency)
	startGate := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(*concurrency)
	done.Add(*concurrency)
	for index := 0; index < *concurrency; index++ {
		go func(index int) {
			defer done.Done()
			ready.Done()
			<-startGate
			started := time.Now()
			request, requestErr := http.NewRequest(http.MethodPost, serverInfo.URLs[index%len(serverInfo.URLs)], bytes.NewReader(payload))
			if requestErr == nil {
				request.Header.Set("Connection", "close")
				var response *http.Response
				response, requestErr = client.Do(request)
				if requestErr == nil {
					statusCodes[index] = response.StatusCode
					if response.TLS == nil || response.TLS.Version != tls.VersionTLS13 {
						requestErr = fmt.Errorf("TLS version mismatch")
					}
					_, copyErr := io.Copy(io.Discard, response.Body)
					closeErr := response.Body.Close()
					if requestErr == nil {
						requestErr = copyErr
					}
					if requestErr == nil {
						requestErr = closeErr
					}
				}
			}
			if requestErr != nil {
				message := strings.ToLower(requestErr.Error())
				switch {
				case strings.Contains(message, "timeout") || strings.Contains(message, "deadline"):
					failures[index] = "timeout"
				case strings.Contains(message, "tls"):
					failures[index] = "TLS failure"
				default:
					failures[index] = "network failure"
				}
			}
			latencies[index] = time.Since(started)
		}(index)
	}
	ready.Wait()
	before, err := readCPU()
	if err != nil {
		panic(err)
	}
	wallStarted := time.Now()
	close(startGate)
	done.Wait()
	wall := time.Since(wallStarted).Seconds()
	after, err := readCPU()
	if err != nil {
		panic(err)
	}

	stats := make([]endpointStat, len(serverInfo.URLs))
	for index := range stats {
		stats[index].Index = index + 1
	}
	statusCounts := map[string]int{}
	failureCounts := map[string]int{}
	successes := 0
	failureTotal := 0
	for index, code := range statusCodes {
		stat := &stats[index%len(stats)]
		stat.Requests++
		if failures[index] != "" {
			failureTotal++
			stat.Failures++
			failureCounts[failures[index]]++
			continue
		}
		statusCounts[strconv.Itoa(code)]++
		if code == http.StatusOK {
			successes++
			stat.Successes++
		} else {
			failureTotal++
			stat.Failures++
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	userCPU := after.user - before.user
	systemCPU := after.system - before.system
	totalCPU := userCPU + systemCPU
	logicalCPUs := runtime.NumCPU()
	result := map[string]any{
		"runtime": runtime.Version(), "worker_model": "goroutines",
		"concurrency": *concurrency, "listeners": len(serverInfo.URLs),
		"request_bytes": *payloadBytes, "response_bytes": 5120,
		"tls": "TLS 1.3", "keep_alive": false,
		"successes": successes, "failures": failureTotal,
		"status_counts": statusCounts, "failure_counts": failureCounts, "endpoint_stats": stats,
		"wall_seconds": wall, "user_cpu_seconds": userCPU, "system_cpu_seconds": systemCPU,
		"total_cpu_seconds": totalCPU, "cpu_ms_per_request": totalCPU / float64(*concurrency) * 1000,
		"average_cores_used":        totalCPU / wall,
		"host_cpu_capacity_percent": totalCPU / wall / float64(logicalCPUs) * 100,
		"requests_per_second":       float64(*concurrency) / wall,
		"latency_p50_ms":            float64(percentile(latencies, .50)) / float64(time.Millisecond),
		"latency_p95_ms":            float64(percentile(latencies, .95)) / float64(time.Millisecond),
		"latency_p99_ms":            float64(percentile(latencies, .99)) / float64(time.Millisecond),
		"latency_max_ms":            float64(latencies[len(latencies)-1]) / float64(time.Millisecond),
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(result)
}
