// Package web embeds the offline operator console in the Go executable.
package web

import "embed"

//go:embed index.html assets
var Files embed.FS
