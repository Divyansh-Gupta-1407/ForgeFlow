// Package migrations embeds the SQL migration files into the Go binary, so a
// deployed binary always carries exactly the schema it was built against and
// never depends on finding .sql files on disk at runtime.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
