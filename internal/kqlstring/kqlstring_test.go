package kqlstring

import "testing"

func TestEscape(t *testing.T) {
	tests := map[string]string{
		"plain":         "plain",
		`a'b"c\d`:       `a\'b\"c\\d`,
		"tab\tnl\ncr\r": `tab\tnl\ncr\r`,
		"nul\x00bell\a": `nul\u0000bell\u0007`,
		"emoji 😀 ü 日本":  "emoji 😀 ü 日本",
	}
	for in, want := range tests {
		if got := Escape(in); got != want {
			t.Errorf("Escape(%q) = %q, want %q", in, got, want)
		}
	}
}
