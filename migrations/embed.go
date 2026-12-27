// Package migrations embeds versioned SQL schemas per service database.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed auth/*.sql catalog/*.sql inventory/*.sql order/*.sql notification/*.sql
var raw embed.FS

// SubFS returns the embedded migration filesystem for the given service directory.
func SubFS(service string) (fs.FS, error) {
	return fs.Sub(raw, service)
}
