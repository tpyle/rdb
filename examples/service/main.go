// Command service is a small notes service over HTTP. Run several
// instances that list each other in PEERS: each one reads and writes its
// own copy of the data, and the copies keep each other up to date.
//
// Settings come from the environment:
//
//	DATA_DIR   directory for the data             (default ./data)
//	HTTP_ADDR  address of the HTTP API            (default :8080)
//	LISTEN     address other instances connect to (default :7000)
//	PEERS      comma separated host:port of all instances
//
// See docker-compose.yml for three instances, and the README next to it
// for requests to try.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
)

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	httpAddr := env("HTTP_ADDR", ":8080")

	// "service healthcheck" asks a running instance whether it is up;
	// the container image has no shell or curl to do it with.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck(httpAddr))
	}

	opts := []rdb.Option{
		rdb.WithMigrations(migrations...),
		tableOptions,
		rdb.WithListen(env("LISTEN", ":7000")),
		rdb.WithLogger(logger),
	}
	if peers := os.Getenv("PEERS"); peers != "" {
		opts = append(opts, rdb.WithPeers(discovery.Static(strings.Split(peers, ",")...)))
	}
	node, err := rdb.Open(env("DATA_DIR", "data"), opts...)
	if err != nil {
		logger.Error("could not open the database", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              httpAddr,
		Handler:           newAPI(node.DB(), node.Status),
		ReadHeaderTimeout: 10 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
		<-stop
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	logger.Info("ready", "http", httpAddr, "node", node.SiteID())
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		logger.Error("HTTP server stopped", "error", err)
	}
	<-done
	if err := node.Close(); err != nil {
		logger.Error("closing the database", "error", err)
		os.Exit(1)
	}
}

// healthcheck returns 0 if the instance on this machine answers.
func healthcheck(httpAddr string) int {
	host := httpAddr
	if strings.HasPrefix(host, ":") {
		host = "127.0.0.1" + host
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + host + "/healthz")
	if err != nil {
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return 1
	}
	return 0
}
