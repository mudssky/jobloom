// Command publish submits an article snapshot after publication.
package main

import (
	"context"
	"fmt"
	"log"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func run(ctx context.Context) error {
	db, err := sqlite.Open(ctx, sqlite.Config{DSN: "articles.db", AutoMigrate: true})
	if err != nil {
		return err
	}
	defer db.Close()
	loom := jl.New(jl.WithBackend(db))
	article := map[string]string{
		"slug": "seaside", "title": "海边散步",
		"body": "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。",
	}
	admission, err := loom.Enqueue(ctx, "search.index", article)
	if err != nil {
		return err
	}
	fmt.Println("queued:", admission.Job.ID)
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
