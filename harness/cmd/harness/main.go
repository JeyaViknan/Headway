// Command harness is Headway's test harness: a mock partner, a load generator and a
// scenario runner that checks every requirement end to end and prints a scorecard.
//
//	harness partner [-addr :9000]          serve the mock partner
//	harness run [all|level1|level2|level3|chaos|<scenario>...]
//	harness list                            list scenarios
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jeyaviknan/headway/harness/api"
	"github.com/jeyaviknan/headway/harness/partner"
	"github.com/jeyaviknan/headway/harness/scenario"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: harness partner|run|list")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch os.Args[1] {
	case "partner":
		fs := flag.NewFlagSet("partner", flag.ExitOnError)
		addr := fs.String("addr", ":9000", "listen address")
		fs.Parse(os.Args[2:]) //nolint:errcheck
		srv := &http.Server{Addr: *addr, Handler: partner.New().Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { <-ctx.Done(); srv.Close() }()
		fmt.Println("mock partner listening on", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	case "list":
		for _, s := range scenario.All {
			fmt.Printf("%-6s %-18s %s\n", s.Level, s.Name, s.Title)
		}
	case "run":
		names := os.Args[2:]
		if len(names) == 0 {
			names = []string{"all"}
		}
		list, err := scenario.Select(names)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		e := &scenario.Env{
			API:        api.New(env("HEADWAY_API", "http://localhost:18080"), env("ADMIN_TOKEN", "dev-admin-token")),
			Partner:    api.NewPartner(env("PARTNER_URL", "http://partner:9000")),
			Run:        "r" + time.Now().Format("0102150405"),
			Ops:        strings.Split(env("OPS_URLS", "http://api:8080,http://worker-1:8080,http://worker-2:8080"), ","),
			Prometheus: env("PROMETHEUS_URL", "http://prometheus:9090"),
			Grafana:    env("GRAFANA_URL", "http://grafana:3000"),
			Compose:    strings.Fields(env("COMPOSE", "docker compose -f /work/docker-compose.yml")),
			Out:        os.Stdout,
		}
		fmt.Printf("Headway harness run %s: %d scenario(s)\n", e.Run, len(list))
		checks := scenario.RunAll(ctx, e, list)
		if out := os.Getenv("SCORECARD_JSON"); out != "" {
			if err := scenario.WriteJSON(out, checks); err != nil {
				fmt.Fprintln(os.Stderr, "writing scorecard:", err)
			}
		}
		if !scenario.Scorecard(os.Stdout, checks) {
			os.Exit(1)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown command", os.Args[1])
		os.Exit(2)
	}
}
