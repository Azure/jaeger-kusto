package metrics

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// QueryType identifies which RED metric a PromQL query targets.
type QueryType int

const (
	QueryTypeLatency  QueryType = iota
	QueryTypeCallRate
	QueryTypeErrorRate
)

// ParsedQuery holds the extracted parameters from a Jaeger-generated PromQL query.
type ParsedQuery struct {
	Type       QueryType
	Quantile   float64  // only for latency queries (e.g. 0.95)
	Services   []string // service_name filter values
	SpanKinds  []string // span_kind filter values
	RateWindow time.Duration
	GroupBy    []string // e.g. ["service_name"] or ["service_name","span_name"]
}

// PromQL string literal: Go-style escapes in double or single quotes (no raw
// newlines), raw content in backticks.
const promStringLit = `"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|` + "`[^`]*`"

// selectorBody matches the inside of a {} selector; quoted values may contain } and ,.
const selectorBody = `((?:[^{}"'` + "`" + `]|` + promStringLit + `)*)`

// Regex patterns for the 3 PromQL query shapes Jaeger generates. They are
// anchored at the start so a malformed leading expression is not skipped; the
// error-rate query matches its numerator and ignores the "/ denominator" tail.
var (
	// histogram_quantile(0.95, sum(rate(duration_milliseconds_bucket{service_name =~ "svc1|svc2", span_kind =~ "SPAN_KIND_SERVER"}[10m])) by (service_name, span_name, le))
	latencyRe = regexp.MustCompile(
		`^\s*histogram_quantile\(\s*([0-9.]+)\s*,\s*sum\(rate\((\w+)_bucket\{` + selectorBody + `\}\[([^\]]+)\]\)\)\s*by\s*\(([^)]+)\)\)`,
	)

	// sum(rate(calls_total{service_name =~ "svc1|svc2", status_code = "STATUS_CODE_ERROR", span_kind =~ "SPAN_KIND_SERVER"}[10m])) by (service_name)
	// sum(rate(calls_total{service_name =~ "svc1|svc2", span_kind =~ "SPAN_KIND_SERVER"}[10m])) by (service_name)
	callRateRe = regexp.MustCompile(
		`^\s*sum\(rate\((\w+)\{` + selectorBody + `\}\[([^\]]+)\]\)\)\s*by\s*\(([^)]+)\)`,
	)

	// One label matcher at the start of the remaining selector, followed by a comma or the end.
	labelMatcherRe = regexp.MustCompile(`^\s*(\w+)\s*(=~|!=|!~|=)\s*(` + promStringLit + `)\s*(?:,|$)`)
)

// labelMatcher is a decoded `label op "value"` matcher.
type labelMatcher struct {
	op    string
	value string
}

// ParsePromQL parses a Jaeger-generated PromQL query into a ParsedQuery.
func ParsePromQL(query string) (*ParsedQuery, error) {
	query = strings.TrimSpace(query)

	// Try latency pattern first
	if m := latencyRe.FindStringSubmatch(query); m != nil {
		quantile, err := parseFloat(m[1])
		if err != nil {
			return nil, fmt.Errorf("invalid quantile %q: %w", m[1], err)
		}
		labels, err := parseLabels(m[3])
		if err != nil {
			return nil, err
		}
		rateWindow, err := parsePromDuration(m[4])
		if err != nil {
			return nil, fmt.Errorf("invalid rate window %q: %w", m[4], err)
		}
		groupBy := parseCSV(m[5])
		// Remove "le" from groupBy since it's histogram-specific
		groupBy = removeElement(groupBy, "le")

		return &ParsedQuery{
			Type:       QueryTypeLatency,
			Quantile:   quantile,
			Services:   labels["service_name"].values(),
			SpanKinds:  labels["span_kind"].values(),
			RateWindow: rateWindow,
			GroupBy:    groupBy,
		}, nil
	}

	// Try call rate / error rate pattern
	if m := callRateRe.FindStringSubmatch(query); m != nil {
		labels, err := parseLabels(m[2])
		if err != nil {
			return nil, err
		}
		rateWindow, err := parsePromDuration(m[3])
		if err != nil {
			return nil, fmt.Errorf("invalid rate window %q: %w", m[3], err)
		}
		groupBy := parseCSV(m[4])

		qtype := QueryTypeCallRate
		if _, hasStatusCode := labels["status_code"]; hasStatusCode {
			qtype = QueryTypeErrorRate
		}

		return &ParsedQuery{
			Type:       qtype,
			Services:   labels["service_name"].values(),
			SpanKinds:  labels["span_kind"].values(),
			RateWindow: rateWindow,
			GroupBy:    groupBy,
		}, nil
	}

	return nil, fmt.Errorf("unrecognized PromQL query pattern: %s", query)
}

// parseLabels parses the matchers of a selector. Only = and =~ matchers are
// kept; negative matchers are ignored.
func parseLabels(s string) (map[string]labelMatcher, error) {
	labels := make(map[string]labelMatcher)
	for strings.TrimSpace(s) != "" {
		m := labelMatcherRe.FindStringSubmatch(s)
		if m == nil {
			return nil, fmt.Errorf("invalid label matcher in %q", s)
		}
		s = s[len(m[0]):]
		if m[2] != "=" && m[2] != "=~" {
			continue
		}
		v, err := unquotePromString(m[3])
		if err != nil {
			return nil, fmt.Errorf("invalid value for label %q: %w", m[1], err)
		}
		labels[m[1]] = labelMatcher{op: m[2], value: v}
	}
	return labels, nil
}

// values returns the literal values a matcher selects. An = matcher is a single
// literal. An =~ matcher is treated as an alternation of literals, the form
// Jaeger emits (regexp.QuoteMeta on each name, joined with |): it is split on
// unescaped | and \X escapes of non-alphanumeric characters are removed. Any
// other regex syntax is kept as literal text rather than rejected.
func (lm labelMatcher) values() []string {
	if lm.op == "=" {
		return []string{lm.value}
	}
	if lm.value == "" {
		return nil
	}
	var result []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			result = append(result, cur.String())
		}
		cur.Reset()
	}
	for i := 0; i < len(lm.value); i++ {
		c := lm.value[i]
		switch {
		case c == '\\' && i+1 < len(lm.value) && !isASCIIAlnum(lm.value[i+1]):
			i++
			cur.WriteByte(lm.value[i])
		case c == '|':
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return result
}

func isASCIIAlnum(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// unquotePromString decodes a PromQL string literal. PromQL uses Go escape
// rules inside double and single quotes; backtick strings are raw.
func unquotePromString(lit string) (string, error) {
	if len(lit) < 2 {
		return "", fmt.Errorf("invalid string literal %s", lit)
	}
	quote := lit[0]
	body := lit[1 : len(lit)-1]
	if quote == '`' {
		return body, nil
	}
	var sb strings.Builder
	for len(body) > 0 {
		r, multibyte, tail, err := strconv.UnquoteChar(body, quote)
		if err != nil {
			return "", fmt.Errorf("invalid string literal %s: %w", lit, err)
		}
		if multibyte {
			sb.WriteRune(r)
		} else {
			sb.WriteByte(byte(r))
		}
		body = tail
	}
	return sb.String(), nil
}

func parseCSV(s string) []string {
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}

func removeElement(slice []string, elem string) []string {
	result := make([]string, 0, len(slice))
	for _, s := range slice {
		if s != elem {
			result = append(result, s)
		}
	}
	return result
}

// parsePromDuration parses a Prometheus duration like "10m", "1h", "30s".
func parsePromDuration(s string) (time.Duration, error) {
	if len(s) == 0 {
		return 0, fmt.Errorf("empty duration")
	}
	suffix := s[len(s)-1]
	numStr := s[:len(s)-1]
	val, err := parseFloat(numStr)
	if err != nil {
		return 0, fmt.Errorf("invalid duration number %q: %w", numStr, err)
	}
	switch suffix {
	case 's':
		return time.Duration(val * float64(time.Second)), nil
	case 'm':
		return time.Duration(val * float64(time.Minute)), nil
	case 'h':
		return time.Duration(val * float64(time.Hour)), nil
	case 'd':
		return time.Duration(val * 24 * float64(time.Hour)), nil
	default:
		return 0, fmt.Errorf("unknown duration unit %q", string(suffix))
	}
}

func parseFloat(s string) (float64, error) {
	var f float64
	_, err := fmt.Sscanf(s, "%f", &f)
	return f, err
}
