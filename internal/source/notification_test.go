package source

import (
	"context"
	"crypto/sha512"
	"fmt"
	"strings"
	"testing"
	"time"
)

const (
	exampleOrigin = "https://dd.weather.gc.ca"
	examplePath   = "/20260101/WXO-DD/alerts/cap/20260101/CWTO/12/T_WWCN11_C_CWTO_202601011200_0000000001.cap"
	exampleBody   = "20260101120000.074 " + exampleOrigin + " " + examplePath
)

func TestV02(t *testing.T) {
	for _, sum := range []string{"d,900150983cd24fb0d6963f7d28e17f72", fmt.Sprintf("s,%x", sha512.Sum512([]byte("abc")))} {
		n, err := ParseNotice([]byte(exampleBody), sum, "1,3,1,0,0", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if n.URL != exampleOrigin+examplePath || n.PublishedAt.Nanosecond() != 74000000 {
			t.Fatal(n)
		}
		if err := n.validateBody([]byte("abc")); err != nil {
			t.Fatal(err)
		}
		for _, invalid := range []string{"abd", "abcd", ""} {
			if n.validateBody([]byte(invalid)) == nil {
				t.Error("accepted invalid payload")
			}
		}
	}
}

func TestDatamartMirror(t *testing.T) {
	b := strings.Replace(exampleBody, "https://dd.weather.gc.ca /", "https://dd1.weather.gc.ca/ ", 1)
	n, err := ParseNotice([]byte(b), "", "", time.Now())
	if err != nil || n.URL != "https://dd1.weather.gc.ca"+examplePath {
		t.Fatalf("mirror: %+v, err %v", n, err)
	}
}

func TestV02Invalid(t *testing.T) {
	for _, s := range []string{
		"missing fields", strings.Replace(exampleBody, "https", "http", 1),
		strings.Replace(exampleBody, "weather.gc.ca", "weather.gc.ca.invalid", 1),
		strings.Replace(exampleBody, "/alerts/cap/", "/alerts/cap/../", 1),
		strings.Replace(exampleBody, "CWTO", "%2e%2e", 1),
		strings.Replace(exampleBody, ".cap", ".grib2", 1),
		exampleBody + "?x=y", strings.Replace(exampleBody, "20260101", "20260932", 1),
	} {
		if _, err := ParseNotice([]byte(s), "", "", time.Now()); err == nil {
			t.Fatal(s)
		}
	}
	for _, a := range [][2]string{{"s,123", ""}, {"d," + strings.Repeat("s", 32), ""}, {"", "1,900000,1,0,0"}, {"", "i,100,2,0,1"}} {
		if _, err := ParseNotice([]byte(exampleBody), a[0], a[1], time.Now()); err == nil {
			t.Fatal(a)
		}
	}
}

func TestDownloadBlocksRewrittenURL(t *testing.T) {
	for _, u := range []string{exampleOrigin + examplePath + "?x=y", "https://example.invalid" + examplePath, "https://@dd.weather.gc.ca" + examplePath, exampleOrigin + "/"} {
		if _, err := (Notice{URL: u}).Download(context.Background()); err == nil || err.Error() != "blocked CAP URL" {
			t.Fatal(u, err)
		}
	}
}
