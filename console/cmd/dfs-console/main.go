// Command dfs-console runs the DFS web management console.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	"github.com/satyam709/distributed-fs/console"
	"github.com/satyam709/distributed-fs/internal/logging"
)

func main() {
	rootCmd := &cobra.Command{
		Use:           "dfs-console",
		Short:         "DFS web management console",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE:          runServe,
	}
	rootCmd.AddCommand(
		&cobra.Command{
			Use:   "serve",
			Short: "Serve the console (the default command)",
			RunE:  runServe,
		},
		&cobra.Command{
			Use:   "hash-password",
			Short: "Read a password from stdin and print its bcrypt hash",
			RunE:  runHashPassword,
		},
	)

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "dfs-console:", err)
		os.Exit(1)
	}
}

func runHashPassword(cmd *cobra.Command, _ []string) error {
	line, err := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
	if err != nil && line == "" {
		return fmt.Errorf("read password: %w", err)
	}
	hash, err := console.HashPassword(strings.TrimRight(line, "\r\n"))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), string(hash))
	return err
}

func runServe(_ *cobra.Command, _ []string) error {
	logger := logging.NewCLogger().With(slog.String("component", "console"))

	cfg, err := console.LoadConfig()
	if err != nil {
		return err
	}

	connectCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	backend, err := console.NewGRPCBackend(connectCtx, cfg.MetadataAddrs)
	cancel()
	if err != nil {
		return err
	}
	defer func() { _ = backend.Close() }()

	// Stage upload manifests under the temp dir: the container runs as a
	// nonroot user with no writable $HOME, so the default cache dir fails.
	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(cfg.MetadataAddrs...),
		dfsclient.WithManifestDir(filepath.Join(os.TempDir(), "dfs-console")),
	)
	if err != nil {
		return fmt.Errorf("create dfs client: %w", err)
	}
	defer func() { _ = client.Close() }()
	files := console.NewSDKFileOps(client, os.TempDir())

	hubCtx, stopHub := context.WithCancel(context.Background())
	defer stopHub()
	hub := console.NewHub(backend, cfg.PollInterval, logger)
	go hub.Run(hubCtx)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           console.NewServer(cfg, backend, files, console.StaticFS(), console.WithHub(hub)),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("console listening", slog.String("addr", cfg.HTTPAddr),
			slog.Any("metadataAddrs", cfg.MetadataAddrs))
		errCh <- srv.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		return err
	case sig := <-sigCh:
		logger.Info("shutdown signal received", slog.String("signal", sig.String()))
	}

	// Stop the hub first: open SSE streams never finish on their own, so
	// Shutdown would wait out its timeout for them.
	stopHub()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	logger.Info("console shut down cleanly")
	return nil
}
