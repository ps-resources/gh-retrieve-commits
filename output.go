package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

var unsafeText = regexp.MustCompile(
	`[\x{0000}-\x{001f}\x{007f}-\x{009f}\x{200b}-\x{200f}\x{2028}-\x{202e}\x{2066}-\x{2069}]+`)

// clean strips terminal escapes and bidi overrides: commit metadata is
// attacker-controlled.
func clean(value string) string { return unsafeText.ReplaceAllString(value, " ") }

// csvCell quotes a value. A leading = + - @ would be run as a formula by Excel
// and Sheets.
func csvCell(value string) string {
	cell := clean(value)
	start := strings.TrimLeftFunc(cell, func(r rune) bool { return unicode.IsSpace(r) || r == '\uFEFF' })
	if start != "" && strings.ContainsRune("=+-@", rune(start[0])) {
		cell = "'" + cell
	}
	return `"` + strings.ReplaceAll(cell, `"`, `""`) + `"`
}

func isoTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

func text[T any](value *T) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(*value)
}

var csvColumns = []struct {
	name  string
	value func(commitRecord) string
}{
	{"repo", func(r commitRecord) string { return r.Repo }},
	{"sha", func(r commitRecord) string { return r.SHA }},
	{"pushed_at", func(r commitRecord) string { return text(r.PushedAt) }},
	{"pushed_by", func(r commitRecord) string { return text(r.PushedBy) }},
	{"push_type", func(r commitRecord) string { return text(r.PushType) }},
	{"pushed_ref", func(r commitRecord) string { return text(r.PushedRef) }},
	{"author_date", func(r commitRecord) string { return text(r.AuthorDate) }},
	{"commit_date", func(r commitRecord) string { return text(r.CommitDate) }},
	{"dates_outside_window", func(r commitRecord) string { return strconv.FormatBool(r.DatesOutsideWindow) }},
	{"author_login", func(r commitRecord) string { return text(r.AuthorLogin) }},
	{"author_name", func(r commitRecord) string { return text(r.AuthorName) }},
	{"author_email", func(r commitRecord) string { return text(r.AuthorEmail) }},
	{"committer_login", func(r commitRecord) string { return text(r.CommitterLogin) }},
	{"committer_name", func(r commitRecord) string { return text(r.CommitterName) }},
	{"committer_email", func(r commitRecord) string { return text(r.CommitterEmail) }},
	{"matched_on", func(r commitRecord) string { return strings.Join(r.MatchedOn, "; ") }},
	{"location", func(r commitRecord) string { return r.Location }},
	{"signature_verified", func(r commitRecord) string { return text(r.SignatureVerified) }},
	{"signature_reason", func(r commitRecord) string { return text(r.SignatureReason) }},
	{"pull_requests", func(r commitRecord) string {
		numbers := make([]string, len(r.PullRequests))
		for i, number := range r.PullRequests {
			numbers[i] = strconv.Itoa(number)
		}
		return strings.Join(numbers, "; ")
	}},
	{"parents", func(r commitRecord) string { return strings.Join(r.Parents, "; ") }},
	{"additions", func(r commitRecord) string { return text(r.Additions) }},
	{"deletions", func(r commitRecord) string { return text(r.Deletions) }},
	{"files", func(r commitRecord) string {
		files := make([]string, len(r.Files))
		for i, file := range r.Files {
			files[i] = file.Status + ": " + file.Filename
		}
		return strings.Join(files, "; ")
	}},
	{"message", func(r commitRecord) string { return r.Message }},
	{"url", func(r commitRecord) string { return r.URL }},
	{"diff_file", func(r commitRecord) string { return text(r.DiffFile) }},
}

func toCSV(commits []commitRecord) string {
	var out strings.Builder
	cells := make([]string, len(csvColumns))
	for i, column := range csvColumns {
		cells[i] = column.name
	}
	out.WriteString(strings.Join(cells, ",") + "\n")
	for _, commit := range commits {
		for i, column := range csvColumns {
			cells[i] = csvCell(column.value(commit))
		}
		out.WriteString(strings.Join(cells, ",") + "\n")
	}
	return out.String()
}

func firstOf(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return "-"
}

func printTable(out io.Writer, commits []commitRecord) {
	rows := [][]string{{"REPO", "COMMIT", "PUSHED", "PUSHED BY", "AUTHOR", "MATCHED ON", "LOCATION", "MESSAGE"}}
	for _, commit := range commits {
		subject, _, _ := strings.Cut(commit.Message, "\n")
		row := []string{
			commit.Repo,
			commit.SHA[:min(len(commit.SHA), 10)],
			firstOf(text(commit.PushedAt), text(commit.CommitDate)+" (commit date)"),
			firstOf(text(commit.PushedBy)),
			firstOf(text(commit.AuthorLogin), text(commit.AuthorEmail)),
			strings.Join(commit.MatchedOn, "+"),
			commit.Location,
			subject,
		}
		for i, cell := range row {
			runes := []rune(clean(cell))
			row[i] = string(runes[:min(len(runes), 60)])
		}
		rows = append(rows, row)
	}
	widths := make([]int, len(rows[0]))
	for _, row := range rows {
		for i, cell := range row {
			widths[i] = max(widths[i], utf8.RuneCountInString(cell))
		}
	}
	for _, row := range rows {
		var line strings.Builder
		for i, cell := range row {
			fmt.Fprintf(&line, "%-*s  ", widths[i], cell)
		}
		fmt.Fprintln(out, strings.TrimRight(line.String(), " "))
	}
}

func writeDiffs(dir string, commits []commitRecord) error {
	for _, commit := range commits {
		if commit.DiffFile == nil {
			continue
		}
		file := filepath.Join(dir, filepath.FromSlash(*commit.DiffFile))
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(file, commit.diff, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func writeJSON(file string, value any) error {
	var out strings.Builder
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		return err
	}
	return os.WriteFile(file, []byte(out.String()), 0o600)
}
