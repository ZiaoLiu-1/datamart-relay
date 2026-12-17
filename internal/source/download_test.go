package source

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type localTransport func(*http.Request) (*http.Response, error)

func (t localTransport) RoundTrip(req *http.Request) (*http.Response, error) { return t(req) }

func TestBoundedDownload(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		size   int
		wantOK bool
	}{
		{"valid", 200, "abc", 3, true},
		{"unexpected length", 200, "abc", 4, false},
		{"too big", 200, strings.Repeat("a", MaxBytes+1), 0, false},
		{"redirect", 302, "abc", 3, false},
		{"throttled", 429, "", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			n := Notice{URL: exampleOrigin + examplePath, Size: tc.size}
			transport := localTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls > 1 || req.URL.String() != n.URL || req.Method != "GET" || !strings.Contains(req.UserAgent(), "DatamartRelay") {
					t.Fatal("unexpected request")
				}
				h := http.Header{"Location": {"https://example.invalid/"}}
				return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})
			b, err := n.download(context.Background(), transport)
			if (err == nil) != tc.wantOK || calls != 1 || err == nil && string(b) != tc.body {
				t.Fatalf("download: %v", err)
			}
		})
	}
}

func TestNoIdleConnectionRetry(t *testing.T) {
	tr := downloadTransport()
	if !tr.DisableKeepAlives || tr == downloadTransport() {
		t.Fatal("each download needs a fresh transport with no reusable connections")
	}
}

func TestTemporaryDownloadClassification(t *testing.T) {
	for _, status := range []int{404, 410, 408, 429, 500, 503, 504} {
		n := Notice{URL: exampleOrigin + examplePath}
		_, err := n.download(context.Background(), localTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(""))}, nil
		}))
		if errors.Is(err, ErrTransientDownload) != (status != 404 && status != 410) {
			t.Fatalf("status=%d err=%v", status, err)
		}
	}
}
