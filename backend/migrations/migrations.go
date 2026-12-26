// Package migrations embeds versioned SQL into the backend binary.
package migrations

import "embed"

//go:embed *.sql
var Files embed.FS
