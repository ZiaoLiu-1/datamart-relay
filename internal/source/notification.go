package source

import (
	"context"
	"crypto/md5" // Existing V02 content identifier only, never used for trust.
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ErrTransientDownload signals an unavailable upstream or interrupted
// transfer. A missing file or mismatched digest is handled separately.
var ErrTransientDownload = errors.New("temporary CAP download failure")

const UserAgent = "DatamartRelay/1.0 (+https://ziaoliu.io/pages/datamart-relay/)"

var capPath = regexp.MustCompile(`^/[0-9]{8}/WXO-DD/alerts/cap/[0-9]{8}/[A-Z0-9]{4}/[0-9]{2}/[A-Za-z0-9_-]{1,192}\.cap$`)

// Notice retains a public V02 file announcement without broker credentials,
// transient routing metadata or broker-generated headers.
type Notice struct {
	PublishedAt time.Time `json:"published_at"`
	ReceivedAt  time.Time `json:"received_at"`
	URL         string    `json:"url"`
	Size        int       `json:"size,omitempty"`
	Sum         string    `json:"sum,omitempty"`
}

func knownOrigin(origin string) bool {
	switch origin {
	case "https://dd.weather.gc.ca", "https://dd1.weather.gc.ca", "https://dd2.weather.gc.ca", "https://hpfx.collab.science.gc.ca":
		return true
	}
	return false
}

// ParseV02 validates the timestamp and the exact HTTPS origin. Callers
// must still restrict the relative path to the product being handled.
func ParseV02(body []byte) (time.Time, string, string, error) {
	if len(body) > 2048 {
		return time.Time{}, "", "", errors.New("oversized V02 notification")
	}
	f := strings.Fields(string(body))
	if len(f) != 3 {
		return time.Time{}, "", "", errors.New("expected a V02 triple")
	}
	pub, err := time.Parse("20060102150405", f[0])
	if err != nil {
		return time.Time{}, "", "", errors.New("invalid V02 publication time")
	}
	origin := strings.TrimSuffix(f[1], "/")
	if !knownOrigin(origin) {
		return time.Time{}, "", "", errors.New("unexpected V02 origin")
	}
	path := "/" + strings.TrimPrefix(f[2], "/")
	return pub, origin, path, nil
}

// ParseNotice only accepts the CAP subtree on an explicit list of HTTPS origins.
// In particular it does not resolve arbitrary URLs from the announcement.
func ParseNotice(body []byte, sum, parts string, receivedAt time.Time) (Notice, error) {
	pub, origin, path, err := ParseV02(body)
	if err != nil {
		return Notice{}, err
	}
	if !capPath.MatchString(path) {
		return Notice{}, errors.New("unexpected V02 CAP path")
	}
	n := Notice{PublishedAt: pub, ReceivedAt: receivedAt.UTC(), URL: origin + path, Sum: sum}
	if parts != "" {
		a := strings.Split(parts, ",")
		if len(a) != 5 || a[0] != "1" {
			return Notice{}, errors.New("expected one complete file")
		}
		size, err := strconv.Atoi(a[1])
		if err != nil || size <= 0 || size > MaxBytes {
			return Notice{}, errors.New("invalid CAP size")
		}
		n.Size = size
	}
	if sum != "" {
		typ, v, _ := strings.Cut(sum, ",")
		if !(typ == "d" && len(v) == 32 || typ == "s" && len(v) == 128) {
			return Notice{}, errors.New("unsupported V02 digest")
		}
		if _, err := hex.DecodeString(v); err != nil {
			return Notice{}, errors.New("invalid V02 digest")
		}
	}
	return n, nil
}

func (n Notice) validateBody(b []byte) error {
	if len(b) == 0 || len(b) > MaxBytes || n.Size > 0 && n.Size != len(b) {
		return errors.New("CAP size mismatch")
	}
	if n.Sum != "" {
		d := fmt.Sprintf("s,%x", sha512.Sum512(b))
		if strings.HasPrefix(n.Sum, "d,") {
			d = fmt.Sprintf("d,%x", md5.Sum(b))
		}
		if !strings.EqualFold(n.Sum, d) {
			return errors.New("V02 content digest mismatch")
		}
	}
	return nil
}

// Download accepts only a previously validated CAP URL and refuses redirects.
func (n Notice) Download(ctx context.Context) ([]byte, error) {
	// A new connection per bounded request prevents hidden retries of stale
	// pooled connections. The live fetcher accounts for each attempt.
	return n.download(ctx, downloadTransport())
}

func downloadTransport() *http.Transport {
	return &http.Transport{DisableKeepAlives: true}
}

func (n Notice) download(ctx context.Context, transport http.RoundTripper) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.URL, nil)
	if err != nil {
		return nil, errors.New("invalid CAP request")
	}
	origin := req.URL.Scheme + "://" + req.URL.Host
	if !knownOrigin(origin) ||
		!capPath.MatchString(req.URL.Path) || n.URL != origin+req.URL.Path {
		return nil, errors.New("blocked CAP URL")
	}
	req.Header.Set("User-Agent", UserAgent)
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.Join(ErrTransientDownload, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout {
		return nil, fmt.Errorf("%w: HTTP %d", ErrTransientDownload, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("CAP HTTP status %d", resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxBytes+1))
	if err != nil {
		return nil, errors.Join(ErrTransientDownload, err)
	}
	if err := n.validateBody(b); err != nil {
		return nil, err
	}
	return b, nil
}
