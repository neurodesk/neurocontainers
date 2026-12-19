package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-github/v61/github"
)

func TestParseTestRunComments(t *testing.T) {
	data, err := os.ReadFile("testdata/test-run-comments.json")
	if err != nil {
		t.Fatalf("read json: %v", err)
	}

	var dump struct {
		Comments []struct {
			Body string `json:"body"`
		} `json:"comments"`
	}

	if err := json.Unmarshal(data, &dump); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	var comments []*github.IssueComment
	for _, c := range dump.Comments {
		body := c.Body
		comments = append(comments, &github.IssueComment{Body: &body})
	}

	entries := parseTestRunEntries(comments)
	if len(entries) == 0 {
		t.Fatalf("expected entries, got 0")
	}

	amico, ok := entries["amico"]
	if !ok {
		t.Fatalf("expected amico entry, not found")
	}
	if amico.ContainerVersion != "2.1.0" {
		t.Fatalf("expected amico version 2.1.0, got %q", amico.ContainerVersion)
	}
	if len(amico.Tests) == 0 {
		t.Fatalf("expected amico tests, got 0")
	}

	progress := []ContainerProgress{{Name: "amico"}}
	report := &TestRunReport{
		Entries: entries,
		Tested:  []TestRunEntry{amico},
	}

	for i := range progress {
		name := progress[i].Name
		entry, ok := report.Entries[name]
		if !ok {
			for _, candidate := range report.Tested {
				if candidate.Container == name {
					entry = candidate
					ok = true
					break
				}
			}
		}
		if !ok {
			t.Fatalf("expected entry for %s", name)
		}
		entryCopy := entry
		progress[i].TestRun = &entryCopy
	}

	if progress[0].TestRun == nil {
		t.Fatalf("expected test run to be attached")
	}
	if len(progress[0].TestRun.Tests) == 0 {
		t.Fatalf("expected attached tests, got 0")
	}
}

func TestParseTestRunSummaryHandlesEmptyValuesWithoutPanic(t *testing.T) {
	summary := parseTestRunSummary("- Containers processed:\n- Passed:   \n- Failed: 3\n- Skipped: 1\n")
	if summary.Failed != 3 || summary.Skipped != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
}

func TestFilterTrustedTestRunCommentsRejectsExternalAuthors(t *testing.T) {
	botLogin := "github-actions[bot]"
	extLogin := "random-user"
	botID := int64(41898282)
	extID := int64(99999)
	noneAssoc := "NONE"
	body := "comment"

	issue := &github.Issue{
		User: &github.User{ID: &botID, Login: &botLogin},
	}
	comments := []*github.IssueComment{
		{User: &github.User{ID: &botID, Login: &botLogin}, Body: &body},
		{User: &github.User{ID: &extID, Login: &extLogin}, AuthorAssociation: &noneAssoc, Body: &body},
	}

	trusted := filterTrustedTestRunComments(comments, issue)
	if len(trusted) != 1 || trusted[0].GetUser().GetLogin() != botLogin {
		t.Fatalf("expected only bot comment to be trusted, got %d", len(trusted))
	}
}

func TestRenderDashboardWritesStaticCSSAndStrictCSP(t *testing.T) {
	outDir := t.TempDir()
	releasesDir := t.TempDir()
	recipesDir := t.TempDir()
	catalogRoot := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(catalogRoot, "domains.json"),
		[]byte(`{"domains":{"neuroimaging":{}}}`),
		0o644,
	); err != nil {
		t.Fatalf("write domains.json: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(catalogRoot, "neuroimaging"), 0o755); err != nil {
		t.Fatalf("mkdir neuroimaging: %v", err)
	}
	if err := os.WriteFile(
		filepath.Join(catalogRoot, "neuroimaging", "apps.json"),
		[]byte(`{"demo":{"apps":{"demo 1.0.0":{}}}}`),
		0o644,
	); err != nil {
		t.Fatalf("write apps.json: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(recipesDir, "demo"), 0o755); err != nil {
		t.Fatalf("mkdir recipe demo: %v", err)
	}
	if err := os.WriteFile(
		filepath.Join(recipesDir, "demo", "build.yaml"),
		[]byte("name: demo\nversion: 1.0.0\n"),
		0o644,
	); err != nil {
		t.Fatalf("write build.yaml: %v", err)
	}

	indexPath, err := renderDashboard(context.Background(), outDir, BuildOptions{
		SkipGitHub: true,
		DataSources: DataSources{
			ReleasesDir: releasesDir,
			RecipesDir:  recipesDir,
			CatalogRoot: catalogRoot,
		},
	})
	if err != nil {
		t.Fatalf("renderDashboard failed: %v", err)
	}
	htmlBytes, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	html := string(htmlBytes)
	if strings.Contains(html, "cdn.tailwindcss.com") || strings.Contains(html, "<script") {
		t.Fatalf("generated dashboard must not embed external CDN or script tags")
	}
	if !strings.Contains(html, "Content-Security-Policy") || !strings.Contains(html, `href="styles.css"`) {
		t.Fatalf("generated dashboard missing CSP meta tag or local styles.css link")
	}
	cssBytes, err := os.ReadFile(filepath.Join(outDir, "styles.css"))
	if err != nil || len(cssBytes) == 0 {
		t.Fatalf("expected non-empty styles.css alongside index.html: %v", err)
	}
}
