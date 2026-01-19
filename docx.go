package docx

import (
	"context"
	"fmt"
	"reflect"

	"github.com/cloudfly/flagx"
	"go.mongodb.org/mongo-driver/v2/bson"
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
	return nil
}

func Collection(name string) *mongo.Collection {
	return client.Database(database).Collection(name)
}

// IndexNameSet will returns the set of scheme index names of scheme.
func IndexNameSet(ctx context.Context, collection string) (map[string]Index, error) {
	indexes := make(map[string]Index)

	models, err := Collection(collection).Indexes().ListSpecifications(ctx)
	if err != nil {
		return nil, err
	}

	for _, model := range models {
		var keyDoc bson.D
		if err := bson.Unmarshal(model.KeysDocument, &keyDoc); err != nil {
			return nil, fmt.Errorf("failed to unmarshal index key for index '%s': %w", model.Name, err)
		}
		fields := make([]string, 0, len(keyDoc))
		for _, elem := range keyDoc {
			fields = append(fields, elem.Key)
		}
		indexes[model.Name] = Index{
			Name:   model.Name,
			Fields: fields,
			Unique: *model.Unique,
		}
	}
	return indexes, nil
}

func collectionName(d any) string {
	if s, ok := d.(string); ok {
		return s
	}

	var t reflect.Type
	for t = reflect.TypeOf(d); t.Kind() == reflect.Ptr || t.Kind() == reflect.Array || t.Kind() == reflect.Slice; {
		t = t.Elem()
	}
	if c, ok := t.(interface {
		Collection() string
	}); ok {
		return c.Collection()
	}

	return t.Name()
}
