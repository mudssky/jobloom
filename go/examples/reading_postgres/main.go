package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"unicode/utf8"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/postgres"
)

type article struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

func estimate(ctx context.Context, job *jl.Job) error {
	var input article
	if err := json.Unmarshal(job.Payload, &input); err != nil {
		return jl.Permanent(err)
	}
	const charsPerSecond = 5
	count := utf8.RuneCountInString(input.Body)
	seconds := (count + charsPerSecond - 1) / charsPerSecond
	result, err := json.Marshal(map[string]any{"title": input.Title, "seconds": seconds})
	if err != nil {
		return err
	}
	job.Result = result
	return ctx.Err()
}

func run(ctx context.Context) error {
	db, err := postgres.Open(ctx, postgres.Config{
		DSN:         os.Getenv("JOBLOOM_DEMO_PG_DSN"),
		Naming:      jl.DatabaseNamingConfig{TablePrefix: "reading_"},
		AutoMigrate: true,
	})
	if err != nil {
		return err
	}
	defer db.Close()
	loom := jl.New(jl.WithBackend(db))
	if err := loom.RegisterJob("article.reading_time", estimate); err != nil {
		return err
	}
	input := article{Title: "海边散步", Body: "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。"}
	admission, err := loom.Enqueue(ctx, "article.reading_time", input)
	if err != nil {
		return err
	}
	if _, err := loom.RunOnce(ctx, "default", 1); err != nil {
		return err
	}

	saved, err := loom.Backend().GetJob(ctx, admission.Job.ID)
	if err != nil {
		return err
	}
	if saved.Status != jl.JobStatusCompleted {
		return fmt.Errorf("job status: %s", saved.Status)
	}
	var result struct {
		Title   string
		Seconds int
	}
	if err := json.Unmarshal(saved.Result, &result); err != nil {
		return err
	}
	fmt.Printf("%s | %s | %d s\n", saved.Status, result.Title, result.Seconds)
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
