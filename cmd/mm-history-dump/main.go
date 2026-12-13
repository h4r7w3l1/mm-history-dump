// Command mm-history-dump ports the --fetch-all path of
// mattermost_parser.py to Go: full history download from the Mattermost
// API into SQLite plus JSON/TSV exports.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"mm-history-dump-go/internal/config"
	"mm-history-dump-go/internal/console"
	"mm-history-dump-go/internal/store"
	"mm-history-dump-go/internal/sync"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Ошибка:", err)
		os.Exit(1)
	}
}

func run() error {
	console.Setup()
	log.SetFlags(0)

	fetchAll := flag.Bool("fetch-all", false, "Загрузить все данные через API")
	skipThreads := flag.Bool("skip-threads", false, "Пропустить загрузку тредов")
	flag.Parse()

	if !*fetchAll {
		flag.Usage()
		return fmt.Errorf("укажите --fetch-all")
	}

	cfg, err := config.Load("config.ini")
	if err != nil {
		return err
	}
	if cfg.APIURL == "" || cfg.APIToken == "" {
		return fmt.Errorf("api_url и api_token должны быть заданы в config.ini")
	}

	db, err := store.Open(cfg.SQLitePath)
	if err != nil {
		return err
	}
	defer db.Close()

	log.Printf("База данных: %s", cfg.SQLitePath)
	return sync.New(cfg, db).FetchAll(*skipThreads)
}
