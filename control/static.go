package control

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static static/panels
var staticFiles embed.FS

func staticHandler() http.Handler {
	sub, err := fs.Sub(staticFiles, "static")
	if err != nil {
		panic(err)
	}
	return http.FileServer(http.FS(sub))
}
