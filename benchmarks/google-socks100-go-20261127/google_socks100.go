// google_socks100 runs an exact 100-way HTTPS burst through a SOCKS5 pool.
// It implements the small SOCKS5 CONNECT handshake directly to stay dependency-free.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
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
	"sync/atomic"
	"syscall"
	"time"
)

type cpuUsage struct {
	user   float64
	system float64
}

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

type proxyStat struct {
	Index     int   `json:"index"`
	Dials     int64 `json:"dials"`
	Successes int   `json:"successes"`
	Failures  int   `json:"failures"`
}

type proxyContextKey struct{}

type result struct {
	Benchmark              string         `json:"benchmark"`
	Timestamp              string         `json:"timestamp"`
	Target                 string         `json:"target"`
	GoVersion              string         `json:"go_version"`
	GOOS                   string         `json:"goos"`
	GOARCH                 string         `json:"goarch"`
	LogicalCPUs            int            `json:"logical_cpus"`
	GOMAXPROCS             int            `json:"gomaxprocs"`
	Concurrency            int            `json:"concurrency"`
	ProxyProtocol          string         `json:"proxy_protocol"`
	ProxyCount             int            `json:"proxy_count"`
	KeepAlive              bool           `json:"keep_alive"`
	Successes              int64          `json:"successes"`
	Failures               int64          `json:"failures"`
	StatusCounts           map[string]int `json:"status_counts"`
	ProxyStats             []proxyStat    `json:"proxy_stats"`
	WallSeconds            float64        `json:"wall_seconds"`
	UserCPUSeconds         float64        `json:"user_cpu_seconds"`
	SystemCPUSeconds       float64        `json:"system_cpu_seconds"`
	TotalCPUSeconds        float64        `json:"total_cpu_seconds"`
	CPUSecondsPerRequest   float64        `json:"cpu_seconds_per_request"`
	AverageCoresUsed       float64        `json:"average_cores_used"`
	HostCPUCapacityPercent float64        `json:"host_cpu_capacity_percent"`
	RequestsPerSecond      float64        `json:"requests_per_second"`
	LatencyP50Milliseconds float64        `json:"latency_p50_ms"`
	LatencyP95Milliseconds float64        `json:"latency_p95_ms"`
	LatencyP99Milliseconds float64        `json:"latency_p99_ms"`
	LatencyMaxMilliseconds float64        `json:"latency_max_ms"`
	FailureExamples        []string       `json:"failure_examples,omitempty"`
}

func readProxyFile(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var proxies []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		host, port, err := net.SplitHostPort(line)
		if err != nil || net.ParseIP(host) == nil {
			return nil, fmt.Errorf("invalid proxy line %d", len(proxies)+1)
		}
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return nil, fmt.Errorf("invalid proxy port on line %d", len(proxies)+1)
		}
		proxies = append(proxies, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(proxies) == 0 {
		return nil, errors.New("proxy file is empty")
	}
	return proxies, nil
}

func socks5Connect(ctx context.Context, proxyAddress, targetAddress string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: -1}
	connection, err := dialer.DialContext(ctx, "tcp", proxyAddress)
	if err != nil {
		return nil, err
	}
	failed := true
	defer func() {
		if failed {
			_ = connection.Close()
		}
	}()
	deadline := time.Now().Add(15 * time.Second)
	if contextDeadline, ok := ctx.Deadline(); ok && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	if err := connection.SetDeadline(deadline); err != nil {
		return nil, err
	}

	if _, err := connection.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		return nil, err
	}
	greeting := make([]byte, 2)
	if _, err := io.ReadFull(connection, greeting); err != nil {
		return nil, err
	}
	if greeting[0] != 0x05 || greeting[1] != 0x00 {
		return nil, fmt.Errorf("SOCKS5 proxy rejected no-auth method")
	}

	host, portText, err := net.SplitHostPort(targetAddress)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid target port")
	}
	if len(host) > 255 {
		return nil, fmt.Errorf("target hostname too long")
	}
	request := []byte{0x05, 0x01, 0x00, 0x03, byte(len(host))}
	request = append(request, host...)
	request = binary.BigEndian.AppendUint16(request, uint16(port))
	if _, err := connection.Write(request); err != nil {
		return nil, err
	}

	header := make([]byte, 4)
	if _, err := io.ReadFull(connection, header); err != nil {
		return nil, err
	}
	if header[0] != 0x05 || header[1] != 0x00 {
		return nil, fmt.Errorf("SOCKS5 CONNECT failed with code %d", header[1])
	}
	addressBytes := 0
	switch header[3] {
	case 0x01:
		addressBytes = 4
	case 0x03:
		length := []byte{0}
		if _, err := io.ReadFull(connection, length); err != nil {
			return nil, err
		}
		addressBytes = int(length[0])
	case 0x04:
		addressBytes = 16
	default:
		return nil, fmt.Errorf("SOCKS5 proxy returned invalid address type")
	}
	if _, err := io.CopyN(io.Discard, connection, int64(addressBytes+2)); err != nil {
		return nil, err
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	failed = false
	return connection, nil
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

func main() {
	proxyFile := flag.String("proxy-file", "", "file containing one SOCKS5 host:port per line")
	target := flag.String("target", "https://www.google.com/generate_204", "HTTPS target")
	concurrency := flag.Int("concurrency", 100, "simultaneous HTTPS requests")
	requestTimeout := flag.Duration("request-timeout", 30*time.Second, "per-request timeout")
	flag.Parse()
	if *proxyFile == "" || *concurrency < 1 {
		fmt.Fprintln(os.Stderr, "-proxy-file is required and -concurrency must be positive")
		os.Exit(2)
	}
	proxies, err := readProxyFile(*proxyFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	proxyDials := make([]atomic.Int64, len(proxies))
	var nextProxy atomic.Uint64
	transport := &http.Transport{
		Proxy:               nil,
		ForceAttemptHTTP2:   false,
		DisableKeepAlives:   true,
		DisableCompression:  true,
		MaxConnsPerHost:     *concurrency,
		TLSHandshakeTimeout: 20 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			index, assigned := ctx.Value(proxyContextKey{}).(int)
			if !assigned {
				index = int(nextProxy.Add(1)-1) % len(proxies)
			}
			proxyDials[index].Add(1)
			return socks5Connect(ctx, proxies[index], address)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: *requestTimeout}

	latencies := make([]time.Duration, *concurrency)
	statusCodes := make([]int, *concurrency)
	proxyIndexes := make([]int, *concurrency)
	failureMessages := make([]string, *concurrency)
	startGate := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(*concurrency)
	done.Add(*concurrency)
	for worker := 0; worker < *concurrency; worker++ {
		go func(index int) {
			defer done.Done()
			proxyIndex := index % len(proxies)
			proxyIndexes[index] = proxyIndex
			ready.Done()
			<-startGate
			started := time.Now()
			requestContext := context.WithValue(context.Background(), proxyContextKey{}, proxyIndex)
			request, err := http.NewRequestWithContext(requestContext, http.MethodGet, *target, nil)
			var response *http.Response
			if err == nil {
				response, err = client.Do(request)
			}
			if err == nil {
				_, copyErr := io.Copy(io.Discard, response.Body)
				closeErr := response.Body.Close()
				if copyErr != nil {
					err = copyErr
				} else if closeErr != nil {
					err = closeErr
				}
				statusCodes[index] = response.StatusCode
			}
			latencies[index] = time.Since(started)
			if err != nil {
				failureMessages[index] = err.Error()
			}
		}(worker)
	}

	ready.Wait()
	before, err := readCPU()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	started := time.Now()
	close(startGate)
	done.Wait()
	wall := time.Since(started).Seconds()
	after, err := readCPU()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	statusCounts := map[string]int{}
	var successes int64
	var failures int64
	var examples []string
	stats := make([]proxyStat, len(proxies))
	for index := range proxies {
		stats[index] = proxyStat{Index: index + 1}
	}
	for index, code := range statusCodes {
		proxyIndex := proxyIndexes[index]
		if failureMessages[index] != "" {
			failures++
			stats[proxyIndex].Failures++
			if len(examples) < 5 {
				// Error strings can contain proxy IPs. Keep only a stable error class.
				message := failureMessages[index]
				switch {
				case strings.Contains(message, "timeout") || strings.Contains(message, "deadline"):
					examples = append(examples, "timeout")
				case strings.Contains(message, "rejected no-auth method"):
					examples = append(examples, "SOCKS5 authentication-method rejected")
				case strings.Contains(message, "SOCKS5 CONNECT failed with code"):
					for code := 1; code <= 8; code++ {
						label := fmt.Sprintf("SOCKS5 CONNECT failed with code %d", code)
						if strings.Contains(message, label) {
							examples = append(examples, label)
							break
						}
					}
				case strings.Contains(message, "SOCKS5"):
					examples = append(examples, "SOCKS5 handshake/connect failure")
				default:
					examples = append(examples, "network or TLS failure")
				}
			}
			continue
		}
		statusCounts[strconv.Itoa(code)]++
		if code == http.StatusNoContent {
			successes++
			stats[proxyIndex].Successes++
		} else {
			failures++
			stats[proxyIndex].Failures++
		}
	}
	sortedLatencies := append([]time.Duration(nil), latencies...)
	sort.Slice(sortedLatencies, func(i, j int) bool { return sortedLatencies[i] < sortedLatencies[j] })
	userCPU := after.user - before.user
	systemCPU := after.system - before.system
	totalCPU := userCPU + systemCPU
	logicalCPUs := runtime.NumCPU()
	for index := range proxies {
		stats[index].Dials = proxyDials[index].Load()
	}
	measured := result{
		Benchmark:              fmt.Sprintf("%d concurrent HTTPS requests to Google through a SOCKS5 pool", *concurrency),
		Timestamp:              time.Now().Format(time.RFC3339Nano),
		Target:                 *target,
		GoVersion:              runtime.Version(),
		GOOS:                   runtime.GOOS,
		GOARCH:                 runtime.GOARCH,
		LogicalCPUs:            logicalCPUs,
		GOMAXPROCS:             runtime.GOMAXPROCS(0),
		Concurrency:            *concurrency,
		ProxyProtocol:          "SOCKS5 with remote DNS",
		ProxyCount:             len(proxies),
		KeepAlive:              false,
		Successes:              successes,
		Failures:               failures,
		StatusCounts:           statusCounts,
		ProxyStats:             stats,
		WallSeconds:            wall,
		UserCPUSeconds:         userCPU,
		SystemCPUSeconds:       systemCPU,
		TotalCPUSeconds:        totalCPU,
		CPUSecondsPerRequest:   totalCPU / float64(*concurrency),
		AverageCoresUsed:       totalCPU / wall,
		HostCPUCapacityPercent: totalCPU / wall / float64(logicalCPUs) * 100,
		RequestsPerSecond:      float64(*concurrency) / wall,
		LatencyP50Milliseconds: float64(percentile(sortedLatencies, 0.50)) / float64(time.Millisecond),
		LatencyP95Milliseconds: float64(percentile(sortedLatencies, 0.95)) / float64(time.Millisecond),
		LatencyP99Milliseconds: float64(percentile(sortedLatencies, 0.99)) / float64(time.Millisecond),
		LatencyMaxMilliseconds: float64(sortedLatencies[len(sortedLatencies)-1]) / float64(time.Millisecond),
		FailureExamples:        examples,
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(measured); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
