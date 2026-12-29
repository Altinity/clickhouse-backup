package server

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseCreateQuerySkipCheckPartsColumns(t *testing.T) {
	api := &APIServer{}
	// The local create handler used to pre-set the skip flag.
	opts := createCommonOptions{skipCheckPartsColumns: true}
	cmd := api.parseCreateQuery(nil, "create", false, false, &opts)
	require.False(t, opts.skipCheckPartsColumns)
	require.Equal(t, "create", cmd)

	query := url.Values{"skip-check-parts-columns": {""}}
	cmd = api.parseCreateQuery(query, "create", false, true, &opts)
	require.True(t, opts.skipCheckPartsColumns)
	require.Equal(t, "create --skip-check-parts-columns --dry-run", cmd)
}
