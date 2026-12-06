package main

import (
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	listeners := flag.Int("listeners", 10, "number of independent HTTPS listeners")
	responseBytes := flag.Int("response-bytes", 5120, "response body size")
	flag.Parse()
	if *listeners < 1 || *responseBytes < 0 {
		fmt.Fprintln(os.Stderr, "invalid listener or response count")
		os.Exit(2)
	}
	body := make([]byte, *responseBytes)
	servers := make([]*httptest.Server, 0, *listeners)
	urls := make([]string, 0, *listeners)
	for range *listeners {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}))
		server.EnableHTTP2 = false
		server.Config.ErrorLog = log.New(io.Discard, "", 0)
		server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13}
		server.StartTLS()
		servers = append(servers, server)
		urls = append(urls, server.URL)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"listeners": len(urls),
		"urls":      urls,
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	for _, server := range servers {
		server.Close()
	}
}
