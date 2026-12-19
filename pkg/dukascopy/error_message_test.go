package dukascopy

import (
	"strings"
	"testing"
)

func TestHTTPStatusErrorSummarizesHTMLBody(t *testing.T) {
	err := &HTTPStatusError{
		StatusCode: 403,
		URL:        "https://example.test/v1/candles",
		Body: `<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 4.01 Transitional//EN">
<HTML><HEAD><TITLE>ERROR: The request could not be satisfied</TITLE></HEAD><BODY>
<H1>403 ERROR</H1>
<HR noshade size="1px">
Request blocked.
</BODY></HTML>`,
	}
	msg := err.Error()
	if strings.ContainsAny(msg, "<>\n") {
		t.Fatalf("expected markup and newlines to be removed, got %q", msg)
	}
	for _, want := range []string{"returned 403 Forbidden", "Request blocked.", "--parallelism"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("expected %q in %q", want, msg)
		}
	}
}

func TestHTTPStatusErrorKeepsPlainBodyAndTruncates(t *testing.T) {
	plain := (&HTTPStatusError{StatusCode: 400, URL: "u", Body: "  bad   request\n"}).Error()
	if plain != "dukascopy api u returned 400 Bad Request: bad request" {
		t.Fatalf("unexpected message: %q", plain)
	}

	long := (&HTTPStatusError{StatusCode: 500, URL: "u", Body: strings.Repeat("x", 600)}).Error()
	if !strings.HasSuffix(long, strings.Repeat("x", errorSummaryLimit)+"...") {
		t.Fatalf("expected body to be truncated, got %q", long)
	}

	empty := (&HTTPStatusError{StatusCode: 502, URL: "u"}).Error()
	if empty != "dukascopy api u returned 502 Bad Gateway" {
		t.Fatalf("unexpected message: %q", empty)
	}
}
