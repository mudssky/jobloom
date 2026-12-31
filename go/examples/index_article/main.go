// Command index_article writes a single article's search record.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

func indexArticle(ctx context.Context, job *jl.Job) error {
	var article struct{ Slug, Title, Body string }
	if err := json.Unmarshal(job.Payload, &article); err != nil {
		return jl.Permanent(err)
	}
	body := []rune(article.Body)
	entry, err := json.Marshal(map[string]string{
		"slug": article.Slug, "title": article.Title, "excerpt": string(body[:min(len(body), 9)]),
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.WriteFile("search-index.json", entry, 0600); err != nil {
		return err
	}
	fmt.Println("indexed:", job.ID)
	return nil
}

func run(ctx context.Context) error {
	db, err := sqlite.Open(ctx, sqlite.Config{DSN: "articles.db"})
	if err != nil {
		return err
	}
	defer db.Close()
	loom := jl.New(jl.WithBackend(db))
	if err := loom.RegisterJob("search.index", indexArticle); err != nil {
		return err
	}
	_, err = loom.RunOnce(ctx, "default", 1)
	return err
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
