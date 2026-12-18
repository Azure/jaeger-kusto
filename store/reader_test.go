package store

import (
	"testing"

	"github.com/Azure/azure-kusto-go/azkustodata/kql"
)

func TestAddTagFilter(t *testing.T) {
	tests := []struct {
		name, k, v, want string
	}{
		{
			name: "plain tag",
			k:    "http.method", v: "GET",
			want: ` | where TraceAttributes["http.method"] == "GET" or ResourceAttributes["http.method"] == "GET"`,
		},
		{
			name: "mapped span kind",
			k:    "span.kind", v: "server",
			want: ` | where SpanKind == "SPAN_KIND_SERVER" or TraceAttributes["span.kind"] == "server" or ResourceAttributes["span.kind"] == "server"`,
		},
		{
			name: "error tag",
			k:    "error", v: "true",
			want: ` | where SpanStatus == 'STATUS_CODE_ERROR' or TraceAttributes["error"] == "true" or ResourceAttributes["error"] == "true"`,
		},
		{
			name: "quotes are escaped",
			k:    `a']`, v: `x' or 1==1 //"\`,
			want: ` | where TraceAttributes["a\']"] == "x\' or 1==1 //\"\\" or ResourceAttributes["a\']"] == "x\' or 1==1 //\"\\"`,
		},
		{
			name: "non-BMP characters are kept as-is",
			k:    "user.mood", v: "happy 😀",
			want: ` | where TraceAttributes["user.mood"] == "happy 😀" or ResourceAttributes["user.mood"] == "happy 😀"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := addTagFilter(kql.New(""), tt.k, tt.v).String()
			if got != tt.want {
				t.Errorf("got  %s\nwant %s", got, tt.want)
			}
		})
	}
}
