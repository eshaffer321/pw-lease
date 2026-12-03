package report

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const DefaultGitHubAPIURL = "https://api.github.com"

// GitHubCommentConfig configures idempotent PR comment upsert via GitHub REST API.
type GitHubCommentConfig struct {
	Token      string
	Repo       string // "owner/repo"
	PRNumber   int
	Marker     string
	APIBaseURL string
	HTTPClient *http.Client
}

// CommentResult describes the created or updated GitHub PR comment.
type CommentResult struct {
	ID      int64  `json:"id"`
	HTMLURL string `json:"html_url"`
	Updated bool   `json:"updated"`
}

var githubPRRefRegex = regexp.MustCompile(`^refs/pull/(\d+)/`)

// DetectGitHubContext reads GITHUB_REPOSITORY and PR number from standard GitHub Actions env vars.
func DetectGitHubContext() (repo string, prNum int) {
	repo = strings.TrimSpace(os.Getenv("GITHUB_REPOSITORY"))
	if ref := strings.TrimSpace(os.Getenv("GITHUB_REF")); ref != "" {
		if m := githubPRRefRegex.FindStringSubmatch(ref); len(m) == 2 {
			if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
				prNum = n
			}
		}
	}
	if prNum == 0 {
		if evPath := strings.TrimSpace(os.Getenv("GITHUB_EVENT_PATH")); evPath != "" {
			if data, err := os.ReadFile(evPath); err == nil {
				var ev struct {
					Number      int `json:"number"`
					PullRequest *struct {
						Number int `json:"number"`
					} `json:"pull_request"`
					Issue *struct {
						Number int `json:"number"`
					} `json:"issue"`
				}
				if json.Unmarshal(data, &ev) == nil {
					switch {
					case ev.PullRequest != nil && ev.PullRequest.Number > 0:
						prNum = ev.PullRequest.Number
					case ev.Issue != nil && ev.Issue.Number > 0:
						prNum = ev.Issue.Number
					case ev.Number > 0:
						prNum = ev.Number
					}
				}
			}
		}
	}
	return repo, prNum
}

// UpsertPRComment finds an existing comment containing cfg.Marker and updates it (PATCH),
// or creates a new PR issue comment (POST) if none exists.
func UpsertPRComment(ctx context.Context, cfg GitHubCommentConfig, body string) (CommentResult, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return CommentResult{}, fmt.Errorf("GITHUB_TOKEN is required to post PR comment")
	}
	if strings.TrimSpace(cfg.Repo) == "" || !strings.Contains(cfg.Repo, "/") {
		return CommentResult{}, fmt.Errorf("valid owner/repo is required (got %q)", cfg.Repo)
	}
	if cfg.PRNumber <= 0 {
		return CommentResult{}, fmt.Errorf("positive PR number is required (got %d)", cfg.PRNumber)
	}

	baseURL := strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultGitHubAPIURL
	}
	marker := strings.TrimSpace(cfg.Marker)
	if marker == "" {
		marker = DefaultMarker
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}

	// 1. Check existing PR comments for our marker.
	listURL := fmt.Sprintf("%s/repos/%s/issues/%d/comments?per_page=100", baseURL, cfg.Repo, cfg.PRNumber)
	var existing []struct {
		ID   int64  `json:"id"`
		Body string `json:"body"`
	}
	if err := ghDoJSON(ctx, hc, cfg.Token, http.MethodGet, listURL, nil, &existing); err != nil {
		return CommentResult{}, fmt.Errorf("list PR comments: %w", err)
	}

	var matchedID int64
	for _, c := range existing {
		if strings.Contains(c.Body, marker) {
			matchedID = c.ID
			break
		}
	}

	payload := map[string]string{"body": body}
	var out struct {
		ID      int64  `json:"id"`
		HTMLURL string `json:"html_url"`
	}

	if matchedID > 0 {
		patchURL := fmt.Sprintf("%s/repos/%s/issues/comments/%d", baseURL, cfg.Repo, matchedID)
		if err := ghDoJSON(ctx, hc, cfg.Token, http.MethodPatch, patchURL, payload, &out); err != nil {
			return CommentResult{}, fmt.Errorf("update PR comment %d: %w", matchedID, err)
		}
		return CommentResult{ID: out.ID, HTMLURL: out.HTMLURL, Updated: true}, nil
	}

	postURL := fmt.Sprintf("%s/repos/%s/issues/%d/comments", baseURL, cfg.Repo, cfg.PRNumber)
	if err := ghDoJSON(ctx, hc, cfg.Token, http.MethodPost, postURL, payload, &out); err != nil {
		return CommentResult{}, fmt.Errorf("create PR comment: %w", err)
	}
	return CommentResult{ID: out.ID, HTMLURL: out.HTMLURL, Updated: false}, nil
}

func ghDoJSON(ctx context.Context, hc *http.Client, token, method, url string, body any, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, r)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("github %s %s returned %d: %s", method, url, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}
