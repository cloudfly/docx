package main

import (
	"embed"
	_ "embed"
	"io/fs"
	"net/http"
)

//go:embed static
var staticDir embed.FS

func init() {
	staticFS, err := fs.Sub(staticDir, "static")
	if err != nil {
		panic(err)
	}
	StaticHandler = http.FileServerFS(staticFS)
}

var StaticHandler http.Handler
