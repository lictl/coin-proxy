// Command coin-proxy is a load-balancing, self-healing proxy for Bitcoin,
// Solana and EVM node APIs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lictl/coin-proxy/internal/proxy"
)

var version = "dev"

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to the YAML config file")
	logLevel := flag.String("log-level", "info", "debug, info, warn or error")
	logJSON := flag.Bool("log-json", false, "log as JSON")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		return
	}

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		fmt.Fprintln(os.Stderr, "invalid -log-level:", err)
		os.Exit(2)
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if *logJSON {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, opts)))
	} else {
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, opts)))
	}

	if err := run(*cfgPath); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(cfgPath string) error {
	m, err := proxy.NewManager(cfgPath)
	if err != nil {
		return err
	}
	defer m.Close()

	// Give the first probe round a moment so traffic starts on known-good
	// upstreams; the background probers keep running afterwards.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	m.ProbeAll(ctx)
	cancel()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go m.WatchFile(sigCtx, 5*time.Second)

	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for range hup {
			if err := m.Reload(); err != nil {
				slog.Error("reload failed", "err", err)
			}
		}
	}()

	cfg := m.Config()
	public := &http.Server{Addr: cfg.Server.Listen, Handler: proxy.PublicHandler(m), ReadHeaderTimeout: 10 * time.Second}
	admin := &http.Server{Addr: cfg.Admin.Listen, Handler: proxy.AdminHandler(m), ReadHeaderTimeout: 10 * time.Second}

	errc := make(chan error, 2)
	for _, s := range []*http.Server{public, admin} {
		go func() {
			slog.Info("listening", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}
	select {
	case err := <-errc:
		return err
	case <-sigCtx.Done():
	}
	slog.Info("shutting down")
	shCtx, shCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shCancel()
	_ = admin.Shutdown(shCtx)
	return public.Shutdown(shCtx)
}
