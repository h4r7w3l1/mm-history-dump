// Command mm-history-dump ports the --fetch-all path of
// mattermost_parser.py to Go: full history download from the Mattermost
// API into SQLite plus JSON/TSV exports.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/console"
	"mm-history-dump-go/internal/job"
	"mm-history-dump-go/internal/mm"
	"mm-history-dump-go/internal/store"
	"mm-history-dump-go/internal/sync"
)

func main() {
	os.Exit(run())
}

func run() int {
	console.Setup()
	log.SetFlags(0)

	fetchAll := flag.Bool("fetch-all", false, "Загрузить все данные через API")
	skipThreads := flag.Bool("skip-threads", false, "Пропустить загрузку тредов")
	full := flag.Bool("full", false, "Пересканировать каналы целиком, игнорируя контрольные точки")
	flag.Parse()

	if !*fetchAll {
		fmt.Fprintln(os.Stderr, "Ошибка: укажите --fetch-all")
		flag.Usage()
		return 2
	}

	cfg, err := config.Load("config.ini")
	if err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка:", err)
		return 2
	}
	if cfg.APIURL == "" || cfg.APIToken == "" {
		fmt.Fprintln(os.Stderr, "Ошибка: api_url и api_token должны быть заданы в config.ini")
		return 2
	}

	tracker := job.NewTracker(cfg.ProgressDir, job.NewID())
	tracker.Begin()

	db, err := store.Open(cfg.SQLitePath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка:", err)
		if _, ferr := tracker.FinishCode(job.StateError, "db_open_failed", err.Error()); ferr == nil {
			log.Printf("Статус задачи: %s (файл: %s)", job.StateError, tracker.Path())
		} else {
			fmt.Fprintln(os.Stderr, "Не удалось записать статус задачи:", ferr)
		}
		return 1
	}
	defer db.Close()

	log.Printf("База данных: %s", cfg.SQLitePath)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	syncer := sync.New(cfg, db).WithTracker(tracker)
	st, err := syncer.FetchAll(ctx, sync.Options{SkipThreads: *skipThreads, Full: *full})

	if st != nil {
		log.Printf("Статус задачи: %s (файл: %s)", st.State, tracker.Path())
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка:", mm.ErrorPrefix(err))
		if st != nil && st.State == job.StateCancelled {
			return 130
		}
		return 1
	}
	if st != nil && st.State == job.StatePartial {
		log.Printf("Частичный успех: часть каналов или тредов загружена не полностью, см. coverage в %s", tracker.Path())
	}
	return 0
}
