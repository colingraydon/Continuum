package metrics

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// This file serves a registry on GET /metrics in the Prometheus text format,
// version 0.0.4, with the headers promhttp sent: the same Content-Type
// (including the name-escaping scheme the scraper asked for), Vary, and gzip
// when the scraper accepts it. Every family name we export is a valid legacy
// name, so the escaping scheme changes only the header, never the body.

const textContentType = "text/plain; version=0.0.4; charset=utf-8; escaping="

// handler serves r. A family whose source cannot be read is left out by its
// collector, so a scrape never fails as a whole.
func (r *registry) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		h := w.Header()
		h.Add("Vary", "Accept")
		h.Add("Vary", "Accept-Encoding")
		h.Set("Content-Type", textContentType+negotiateEscaping(req.Header.Get("Accept")))
		var out io.Writer = w
		if acceptsGzip(req.Header.Values("Accept-Encoding")) {
			h.Set("Content-Encoding", "gzip")
			gz := gzipPool.Get().(*gzip.Writer)
			gz.Reset(w)
			defer func() {
				_ = gz.Close()
				gzipPool.Put(gz)
			}()
			out = gz
		}
		// A write error means the scraper went away; there is no one to tell.
		_ = writeText(out, r.gather())
	})
}

var gzipPool = sync.Pool{New: func() any { return gzip.NewWriter(nil) }}

// writeText writes fams in the text format: per family a HELP and a TYPE
// line, then its samples.
func writeText(w io.Writer, fams []family) error {
	var buf bytes.Buffer
	for _, f := range fams {
		buf.WriteString("# HELP ")
		buf.WriteString(f.name)
		buf.WriteByte(' ')
		buf.WriteString(helpEscaper.Replace(f.help))
		buf.WriteString("\n# TYPE ")
		buf.WriteString(f.name)
		buf.WriteByte(' ')
		buf.WriteString(f.kind.String())
		buf.WriteByte('\n')
		for _, s := range f.samples {
			writeSample(&buf, f.name, s)
		}
	}
	_, err := buf.WriteTo(w)
	return err
}

func writeSample(buf *bytes.Buffer, name string, s sample) {
	buf.WriteString(name)
	buf.WriteString(s.suffix)
	for i, l := range s.labels {
		if i == 0 {
			buf.WriteByte('{')
		} else {
			buf.WriteByte(',')
		}
		buf.WriteString(l.name)
		buf.WriteString(`="`)
		buf.WriteString(labelEscaper.Replace(l.value))
		buf.WriteByte('"')
	}
	if len(s.labels) > 0 {
		buf.WriteByte('}')
	}
	buf.WriteByte(' ')
	buf.WriteString(formatFloat(s.value))
	buf.WriteByte('\n')
}

// The text format escapes backslash and newline in HELP text, and those plus
// the double quote in label values.
var (
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
	labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
)

// mediaRange is one parsed clause of an Accept header.
type mediaRange struct {
	typ, subtype string
	q            float64
	params       map[string]string
}

// parseAccept splits an Accept header into its clauses, highest q first, as
// the parser promhttp used (goautoneg) did. Clauses of equal q keep their
// order, and a clause without a subtype is skipped (a bare "*" is */*).
func parseAccept(header string) []mediaRange {
	var out []mediaRange
	for part := range strings.SplitSeq(header, ",") {
		fields := strings.Split(part, ";")
		c := mediaRange{q: 1, params: map[string]string{}}
		var ok bool
		c.typ, c.subtype, ok = strings.Cut(strings.TrimSpace(fields[0]), "/")
		if !ok && c.typ == "*" {
			c.subtype = "*"
		} else if !ok || c.typ == "" || strings.Contains(c.subtype, "/") {
			continue
		}
		for _, p := range fields[1:] {
			k, v, _ := strings.Cut(p, "=")
			k, v = strings.TrimSpace(k), strings.TrimSpace(v)
			if k == "q" {
				c.q, _ = strconv.ParseFloat(v, 32)
			} else {
				c.params[k] = v
			}
		}
		out = append(out, c)
	}
	slices.SortStableFunc(out, func(a, b mediaRange) int { return cmp.Compare(b.q, a.q) })
	return out
}

// negotiateEscaping picks the escaping scheme for the Content-Type the way
// promhttp's negotiation (expfmt.NegotiateAccept) did: the last valid
// escaping parameter among the Accept clauses, highest q first, up to the
// first clause promhttp would have served. That is text 0.0.4 or one of the
// protobuf formats; we serve text for both, which every scraper that offers
// protobuf also accepts. With no such parameter it is underscores.
func negotiateEscaping(accept string) string {
	scheme := "underscores"
	for _, c := range parseAccept(accept) {
		switch e := c.params["escaping"]; e {
		case "allow-utf-8", "underscores", "dots", "values":
			scheme = e
		}
		if servedByPromhttp(c) {
			break
		}
	}
	return scheme
}

// servedByPromhttp reports whether promhttp's default formats matched c.
func servedByPromhttp(c mediaRange) bool {
	if c.typ == "application" && c.subtype == "vnd.google.protobuf" {
		switch c.params["encoding"] {
		case "delimited", "text", "compact-text":
			return c.params["proto"] == "io.prometheus.client.MetricFamily"
		}
		return false
	}
	version := c.params["version"]
	if version == "" && c.typ == "text" && c.subtype == "plain" {
		version = "0.0.4"
	}
	return (c.typ == "text" || c.typ == "*") && (c.subtype == "plain" || c.subtype == "*") && version == "0.0.4"
}

// acceptsGzip picks between identity and gzip as promhttp did: the offer
// with the highest q in Accept-Encoding, identity winning ties, and identity
// when nothing is acceptable. Codings match case-sensitively, as there.
func acceptsGzip(acceptEncoding []string) bool {
	best, bestQ := "identity", -1.0
	var codings []coding
	for _, h := range acceptEncoding {
		codings = append(codings, parseCodings(h)...)
	}
	for _, offer := range []string{"identity", "gzip"} {
		for _, c := range codings {
			if c.q > bestQ && (c.name == "*" || c.name == offer) {
				best, bestQ = offer, c.q
			}
		}
	}
	return best == "gzip" && bestQ > 0
}

// coding is one clause of an Accept-Encoding header.
type coding struct {
	name string
	q    float64
}

// parseCodings parses one Accept-Encoding value the way promhttp's parser
// (gddo's httputil/header) did. That parser stops at the first clause it
// cannot read, so a value that starts with a space, has a parameter other
// than q, or has a q outside 0-1 keeps only the clauses before it.
func parseCodings(s string) []coding {
	var out []coding
	for {
		name, rest := cutToken(s)
		if name == "" {
			return out
		}
		c := coding{name: name, q: 1}
		rest = strings.TrimLeft(rest, " \t")
		if p, ok := strings.CutPrefix(rest, ";"); ok {
			p, ok = strings.CutPrefix(strings.TrimLeft(p, " \t"), "q=")
			if !ok {
				return out
			}
			if c.q, rest = cutQuality(p); c.q < 0 {
				return out
			}
		}
		out = append(out, c)
		rest, ok := strings.CutPrefix(strings.TrimLeft(rest, " \t"), ",")
		if !ok {
			return out
		}
		s = strings.TrimLeft(rest, " \t")
	}
}

// cutToken returns the leading run of HTTP token characters (and '/') of s.
func cutToken(s string) (token, rest string) {
	i := strings.IndexFunc(s, func(r rune) bool {
		return r <= ' ' || r >= 0x7f || (r != '/' && strings.ContainsRune(`()<>@,;:\"[]?={}`, r))
	})
	if i < 0 {
		return s, ""
	}
	return s[:i], s[i:]
}

// cutQuality parses a q value ("0", "1", "0.5") from the start of s, or
// returns -1 if there is none.
func cutQuality(s string) (q float64, rest string) {
	if s == "" || (s[0] != '0' && s[0] != '1') {
		return -1, ""
	}
	q, s = float64(s[0]-'0'), s[1:]
	frac, ok := strings.CutPrefix(s, ".")
	if !ok {
		return q, s
	}
	n, d, i := 0, 1, 0
	for ; i < len(frac) && frac[i] >= '0' && frac[i] <= '9'; i++ {
		n, d = n*10+int(frac[i]-'0'), d*10
	}
	return q + float64(n)/float64(d), frac[i:]
}
