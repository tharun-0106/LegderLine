package resultsdoc

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	aBegin, aEnd = "<!-- a:begin -->", "<!-- a:end -->"
	bBegin, bEnd = "<!-- b:begin -->", "<!-- b:end -->"
)

func TestReplace(t *testing.T) {
	t.Parallel()
	section := aBegin + "\nnew\n" + aEnd + "\n"
	tests := []struct {
		name, doc, want string
	}{
		{"replaces existing", "# R\n\nbefore\n\n" + aBegin + "\nold\nold\n" + aEnd + "\n\nafter\n", "# R\n\nbefore\n\n" + section + "\nafter\n"},
		{"empty pair", "# R\n\n" + aBegin + "\n" + aEnd + "\n", "# R\n\n" + section},
		{"appends when missing", "# R", "# R\n\n" + section},
		{"appends after trailing newline", "# R\n", "# R\n\n" + section},
		{
			"leaves another generator's section alone",
			aBegin + "\nold\n" + aEnd + "\n\n" + bBegin + "\nB\n" + bEnd + "\n",
			section + "\n" + bBegin + "\nB\n" + bEnd + "\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Replace(tc.doc, aBegin, aEnd, section)
			require.Equal(t, tc.want, got)
			require.Equal(t, got, Replace(got, aBegin, aEnd, section), "idempotent")
		})
	}
}

func TestWriteTwoSections(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "RESULTS.md")
	a := aBegin + "\nA1\n" + aEnd + "\n"
	b := bBegin + "\nB1\n" + bEnd + "\n"
	require.NoError(t, Write(path, aBegin, aEnd, a))
	require.NoError(t, Write(path, bBegin, bEnd, b))
	require.NoError(t, Write(path, aBegin, aEnd, aBegin+"\nA2\n"+aEnd+"\n"))

	got, err := os.ReadFile(path) //nolint:gosec // G304: test temp file
	require.NoError(t, err)
	require.Equal(t, header+"\n"+aBegin+"\nA2\n"+aEnd+"\n\n"+b, string(got))
}
