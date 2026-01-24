package main

import (
	"context"
	_ "embed"
	"fmt"
	"net/http"

	_log "github.com/cloudfly/docx/lib/log"
	"github.com/cloudfly/flagx"
	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

var (
	mongoUrl    = flagx.NewString("mongo.uri", "mongodb://127.0.0.1:27017", "the uri of mongodb server")
	listenAddr  = flagx.NewString("listen", "127.0.0.1:9527", "the listen addr of http server")
	enableAdmin = flagx.NewBool("admin", false, "enable admin view")
)

var (
	database string = "docx"
	client   *mongo.Client
	db       *mongo.Database
)

func connect(ctx context.Context) error {
	uri, err := connstring.ParseAndValidate(*mongoUrl)
	if err != nil {
		return fmt.Errorf("parse mongodb uri %q error: %w", *mongoUrl, err)
	}
	if uri.Database == "" {
		return fmt.Errorf("no database specified in mongodb uri %q, it should be like mongodb://127.0.0.1:27017/DatabaseName", *mongoUrl)
	}
	log.Ctx(ctx).Info().Str("uri", *mongoUrl).Msg("Connecting to mongodb server")
	database = uri.Database
	client, err = mongo.Connect(options.Client().ApplyURI(*mongoUrl))
	if err != nil {
		return fmt.Errorf("connect to mongodb server %q error: %w", *mongoUrl, err)
	}
	db = client.Database(database)
	return nil
}

// Run http server and connect to mongodb server.
func main() {
	flagx.Parse()
	ctx := context.Background()
	ctx = _log.Init(ctx)

	if err := connect(ctx); err != nil {
		log.Ctx(ctx).Fatal().Err(err).Msg("Failed to connect to mongodb server")
		return
	}

	mux := http.DefaultServeMux

	if *enableAdmin {
		mux.Handle("/admin/", http.StripPrefix("/admin/", StaticHandler))
	}
	mux.Handle("/docs/", http.HandlerFunc(DocHandler))
	mux.Handle("/ping", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("pong"))
	}))

	log.Ctx(ctx).Info().Str("addr", *listenAddr).Msg("Starting http server")
	if err := http.ListenAndServe(*listenAddr, mux); err != nil {
		log.Ctx(ctx).Fatal().Err(err).Msg("Failed to start http server")
		return
	}
}
