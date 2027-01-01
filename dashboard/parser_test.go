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
	amico := entries["amico"]
	if amico.ContainerVersion != "2.1.0" || amico.Status != TestRunStatusFailed {
		t.Fatalf("unexpected amico result: %+v", amico)
	}
	if amico.Info.TestsPassed != 1 || amico.Info.TestsFailed != 1 || amico.Info.TestsTotal != 2 || len(amico.Tests) != 2 {
		t.Fatalf("inconsistent test breakdown: %+v", amico)
	}
	version, imported := amico.Tests[0], amico.Tests[1]
	if version.Status != TestRunStatusPassed || strings.TrimSpace(version.Stdout) != "AMICO 2.1.0" || version.Stderr != "" {
		t.Errorf("unexpected version output: %+v", version)
	}
	if imported.Name != "amico import" || imported.Status != TestRunStatusFailed ||
		imported.ReturnCode == nil || *imported.ReturnCode != 1 || !strings.Contains(imported.Stderr, "No module named 'amico'") {
		t.Errorf("missing import failure diagnostics: %+v", imported)
	}
	if ants := entries["ants"]; ants.Status != TestRunStatusPassed || len(ants.Tests) != 1 || ants.Tests[0].Name != "antsRegistration available" {
		t.Errorf("unexpected result for second container: %+v", ants)
	}
}

func TestParseTestRunSummaryKeepsCountsAfterBlankFields(t *testing.T) {
	body := "- Containers processed:\n- Passed:   \n- Failed: 3\n- Skipped: 1\n"
	if got := parseTestRunSummary(body); got != (TestRunSummary{Failed: 3, Skipped: 1}) {
		t.Fatalf("unexpected summary: %+v", got)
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
