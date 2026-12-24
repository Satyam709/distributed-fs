//go:build consoleweb

package console

import "embed"

// distFS is the web UI built by make console-web.
//
//go:embed all:web/dist
var distFS embed.FS

func init() {
	builtUI = mustSub(distFS, "web/dist")
}
