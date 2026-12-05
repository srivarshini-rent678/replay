// Package ui serves the run viewer: a read-only web page that shows each run's
// history, where a worker was lost, and which steps came from history instead
// of running again.
//
//	GET /ui              overview: counts, charts over ?range=, recent recoveries
//	GET /ui/runs         the runs, filtered by ?status=, 100 a page (?before=)
//	GET /ui/runs/{id}    one run: its replay strip (?view=sequence or time) and its journal
//	GET /ui/static/...   CSS, JavaScript and fonts
package ui

import (
	"bytes"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/srivarshini-rent678/replay/internal/store"
)

//go:embed templates/*.html
var templateFiles embed.FS

//go:embed static
var staticFiles embed.FS

var funcs = template.FuncMap{
	"duration": formatDuration,
	"time":     func(t time.Time) string { return t.Local().Format("2006-01-02 15:04:05") },
	"add":      func(a, b int) int { return a + b },
	"add2":     func(a, b float64) float64 { return a + b },
	"pct":      func(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) + "%" },
	"ago":      func(t time.Time) string { return ago(t, time.Now()) },
	"short":    func(id string) string { return id[:min(len(id), 8)] },
}

// page parses the layout with one page's template.
func page(name string) *template.Template {
	return template.Must(template.New("").Funcs(funcs).ParseFS(templateFiles, "templates/layout.html", "templates/"+name))
}

var (
	overviewTemplate = page("overview.html")
	runsTemplate     = page("runs.html")
	runTemplate      = page("run.html")
)

// Handler serves the viewer under /ui.
func Handler(st store.Store) http.Handler {
	mux := http.NewServeMux()
	static, _ := fs.Sub(staticFiles, "static") // cannot fail
	mux.Handle("GET /ui/static/", http.StripPrefix("/ui/static/", http.FileServerFS(static)))
	mux.HandleFunc("GET /ui", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("range")
		if name != "" && !slices.ContainsFunc(ranges, func(t timeRange) bool { return t.Name == name }) {
			http.Error(w, "unknown range", http.StatusBadRequest)
			return
		}
		p, err := loadOverviewPage(r.Context(), st, name, time.Now())
		if err != nil {
			serverError(w, err)
			return
		}
		render(w, overviewTemplate, p)
	})
	mux.HandleFunc("GET /ui/runs", func(w http.ResponseWriter, r *http.Request) {
		status, before := r.URL.Query().Get("status"), r.URL.Query().Get("before")
		if !slices.Contains(filters, status) {
			http.Error(w, "unknown status", http.StatusBadRequest)
			return
		}
		o, err := loadOverview(r.Context(), st)
		if err != nil {
			serverError(w, err)
			return
		}
		runs, older, err := loadRuns(r.Context(), st, status, before)
		if err != nil {
			serverError(w, err)
			return
		}
		render(w, runsTemplate, runsPage{
			Overview: o, Nav: "runs", Active: o.Running+o.Waiting > 0, Filters: o.filters(),
			Status: status, Runs: runs, Before: before, Older: older,
		})
	})
	mux.HandleFunc("GET /ui/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		view := r.URL.Query().Get("view")
		switch view {
		case "":
			view = "sequence"
		case "sequence", "time":
		default:
			http.Error(w, "unknown view", http.StatusBadRequest)
			return
		}
		v, err := loadRun(r.Context(), st, r.PathValue("id"))
		if err != nil {
			serverError(w, err)
			return
		}
		v.View = view
		render(w, runTemplate, v)
	})
	return mux
}

// Routes serves the viewer under /ui, redirects / to it, and sends every
// other request to the API.
func Routes(api, viewer http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", api)
	mux.Handle("/ui", viewer)
	mux.Handle("/ui/", viewer)
	mux.Handle("GET /{$}", http.RedirectHandler("/ui", http.StatusFound))
	return mux
}

func render(w http.ResponseWriter, t *template.Template, data any) {
	var buf bytes.Buffer
	if err := t.ExecuteTemplate(&buf, "layout", data); err != nil {
		serverError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(buf.Bytes())
}

func serverError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "run not found", http.StatusNotFound)
		return
	}
	slog.Error("ui", "err", err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

// formatDuration is short and readable: 340ms, 3.2s, 2m05s, 1h02m.
func formatDuration(d time.Duration) string {
	switch {
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	case d < time.Minute:
		return fmt.Sprintf("%.1fs", d.Seconds())
	case d < time.Hour:
		return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
	default:
		return fmt.Sprintf("%dh%02dm", int(d.Hours()), int(d.Minutes())%60)
	}
}
