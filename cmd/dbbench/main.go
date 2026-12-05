// Command dbbench runs the SIS #3 database experiments. See scripts/run_all.sh.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"
)

type options struct {
	dsn, replica, variant, out string
	workers, pool, rate, run   int
	ops                        int
	warmup, duration           time.Duration
}

func main() {
	experiments := map[string]func(context.Context, options) error{
		"explain": explainExperiment, "queries": queriesExperiment, "mixed": mixedExperiment,
		"writes": writesExperiment, "replica": replicaExperiment, "lag": lagExperiment,
		"connect-each": connectEachExperiment, "pool-size": poolSizeExperiment,
		"many-clients": manyClientsExperiment, "summary": summaryExperiment,
	}
	if len(os.Args) < 2 || experiments[os.Args[1]] == nil {
		fmt.Println("usage: dbbench explain|queries|mixed|writes|replica|lag|connect-each|pool-size|many-clients|summary [flags]")
		os.Exit(2)
	}
	var o options
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	fs.StringVar(&o.dsn, "dsn", "postgres://postgres@127.0.0.1:55432/polls_s2?sslmode=disable", "primary (or PgBouncer) DSN")
	fs.StringVar(&o.replica, "replica", "", "replica DSN")
	fs.StringVar(&o.variant, "variant", "dev", "label of the configuration under test")
	fs.StringVar(&o.out, "out", "results", "output directory")
	fs.IntVar(&o.workers, "workers", 8, "concurrent clients")
	fs.IntVar(&o.pool, "pool", 20, "database connections")
	fs.IntVar(&o.rate, "rate", 3000, "offered queries per second (mixed)")
	fs.IntVar(&o.ops, "ops", 3000, "connections to open (connect-each)")
	fs.IntVar(&o.run, "run", 1, "run number")
	fs.DurationVar(&o.warmup, "warmup", 3*time.Second, "warm-up, not measured")
	fs.DurationVar(&o.duration, "duration", 10*time.Second, "measured time")
	_ = fs.Parse(os.Args[2:])

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := experiments[os.Args[1]](ctx, o); err != nil {
		log.Fatal(err)
	}
}
