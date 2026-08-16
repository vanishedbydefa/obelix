// Package migrations embeds the goose SQL migration files so they ship
// inside the obelixd binary instead of depending on files present at runtime.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
