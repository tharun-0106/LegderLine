// Package resultsdoc keeps generated sections of docs/RESULTS.md up to
// date. Each generator (bench, chaos) owns the text between its own pair of
// HTML comment markers; everything else in the file is left alone.
package resultsdoc

import (
	"errors"
	"io/fs"
	"os"
	"strings"
)

// header starts a RESULTS.md that does not exist yet.
const header = "# Ledgerline — Results\n\nMeasured evidence for the claims in DESIGN.md (§12).\n"

// Replace returns doc with the text from begin through end (and the newline
// after end) replaced by section, or with section appended if doc has no
// such pair. section is expected to start with begin and end with end.
func Replace(doc, begin, end, section string) string {
	i := strings.Index(doc, begin)
	j := strings.Index(doc, end)
	if i >= 0 && j > i {
		rest := doc[j+len(end):]
		rest = strings.TrimPrefix(rest, "\n")
		return doc[:i] + section + rest
	}
	if !strings.HasSuffix(doc, "\n") {
		doc += "\n"
	}
	return doc + "\n" + section
}

// Write puts section into the file at path with Replace. A missing file is
// created with a short header.
func Write(path, begin, end, section string) error {
	old, err := os.ReadFile(path) //nolint:gosec // G304: the caller's output path
	if errors.Is(err, fs.ErrNotExist) {
		old = []byte(header)
	} else if err != nil {
		return err
	}
	return os.WriteFile(path, []byte(Replace(string(old), begin, end, section)), 0o644) //nolint:gosec // G306: a docs file
}
