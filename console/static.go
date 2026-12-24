package console

import (
	"embed"
	"io/fs"
)

// placeholderFS is served when the binary is built without the web UI.
//
//go:embed all:web/dist-placeholder
var placeholderFS embed.FS

// builtUI is the built web UI (web/dist). static_consoleweb.go sets it
// when the binary is built with -tags consoleweb.
var builtUI fs.FS

// StaticFS returns the files of the single-page UI: the real build when
// the binary is built with -tags consoleweb (make build-console), else a
// placeholder page that says how to build it. Without the tag neither
// go test nor the linter needs Node or web/dist.
func StaticFS() fs.FS {
	if builtUI != nil {
		return builtUI
	}
	return mustSub(placeholderFS, "web/dist-placeholder")
}

func mustSub(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic("console: embedded " + dir + ": " + err.Error())
	}
	return sub
}
