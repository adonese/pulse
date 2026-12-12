package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/adonese/pulse/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"
)

func execute() int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd := newCommand(func(ctx context.Context, cfg config.Config) error {
		gin.SetMode(gin.ReleaseMode)
		return run(ctx, cfg, logger)
	})
	if err := cmd.ExecuteContext(ctx); err != nil {
		logger.Error("pulse stopped", "error", err)
		return 1
	}
	return 0
}

func newCommand(start func(context.Context, config.Config) error) *cobra.Command {
	serve := func(mode string) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(mode)
			if err != nil {
				return err
			}
			return start(cmd.Context(), cfg)
		}
	}
	root := &cobra.Command{
		Use: "pulse", Short: "Serve market alerts using the configured PULSE_FEED",
		Version: version, Args: cobra.NoArgs, RunE: serve(""),
		SilenceUsage: true, SilenceErrors: true,
	}
	root.SetVersionTemplate("{{.Version}}\n")
	root.AddCommand(
		&cobra.Command{Use: "serve", Short: "Run with PULSE_FEED (default manual)", Args: cobra.NoArgs, RunE: serve("")},
		&cobra.Command{Use: "live", Short: "Run with the Twelve Data feed", Args: cobra.NoArgs, RunE: serve("twelve")},
		&cobra.Command{Use: "healthcheck", Short: "Check readiness at PULSE_ADDR", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				return healthcheck(cmd.Context())
			}},
		&cobra.Command{Use: "version", Short: "Print the Pulse version", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				_, err := fmt.Fprintln(cmd.OutOrStdout(), version)
				return err
			}},
	)
	return root
}

func healthcheck(ctx context.Context) error {
	addr := os.Getenv("PULSE_ADDR")
	if addr == "" {
		addr = config.DefaultAddr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/readyz", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("readiness check returned %s", resp.Status)
	}
	return nil
}
