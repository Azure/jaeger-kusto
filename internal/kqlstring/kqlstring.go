// Package kqlstring escapes values for use inside KQL string literals.
package kqlstring

import (
	"fmt"
	"strings"
	"unicode"
)

// Escape escapes s for use inside a single- or double-quoted KQL string literal.
// Backslashes, quotes and control characters are escaped; all other UTF-8 text,
// including characters outside the Basic Multilingual Plane, is kept as-is.
func Escape(s string) string {
	var sb strings.Builder
	for _, c := range s {
		switch c {
		case '\\':
			sb.WriteString(`\\`)
		case '\'':
			sb.WriteString(`\'`)
		case '"':
			sb.WriteString(`\"`)
		case '\t':
			sb.WriteString(`\t`)
		case '\n':
			sb.WriteString(`\n`)
		case '\r':
			sb.WriteString(`\r`)
		default:
			if unicode.IsControl(c) {
				// Control characters are all within the BMP, so four hex digits suffice.
				fmt.Fprintf(&sb, `\u%04x`, c)
			} else {
				sb.WriteRune(c)
			}
		}
	}
	return sb.String()
}

// Quote returns s as an escaped, double-quoted KQL string literal.
func Quote(s string) string {
	return `"` + Escape(s) + `"`
}
