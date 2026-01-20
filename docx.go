package docx

import (
	"fmt"

	"github.com/cloudfly/flagx"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

const (
	versionCollection = "docx_version"
	idIndexName       = "_id_"
	createAtIndexName = "idx_meta_createAt"
)

var (
	mongoUrl = flagx.NewString("docx.mongo.uri", "mongodb://127.0.0.1:27017", "the uri of mongodb server")
)

var (
	database string = "docx"
	client   *mongo.Client
	db       *mongo.Database
)

// Connect to the mongodb server by the uri and database specified in flags.
func Connect() error {
	uri, err := connstring.ParseAndValidate(*mongoUrl)
	if err != nil {
		return err
	}
	if uri.Database == "" {
		return fmt.Errorf("no database specified in mongodb uri, it should be like mongodb://127.0.0.1:27017/DatabaseName")
	}
	database = uri.Database
	client, err = mongo.Connect(options.Client().ApplyURI(*mongoUrl))
	if err != nil {
		return err
	}
	db = client.Database(database)
	return nil
}
