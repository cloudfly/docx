package docx

import (
	"context"
	"fmt"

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

// IndexNameSet will returns the set of scheme index names of scheme.
func IndexNameSet(ctx context.Context, collection string) (map[string]Index, error) {
	indexes := make(map[string]Index)

	models, err := db.Collection(collection).Indexes().ListSpecifications(ctx)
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

var (
	builtinIndexes = []Index{
		{
			Name:   createAtIndexName,
			Fields: []string{CreateAtKey},
			Unique: false,
		},
	}
)

// getNewVersion will get new version of the scheme (by find the old version,
// increase it and then return the new version)
func getNewVersion(ctx context.Context, name string, n int64) (int64, error) {
	// Try to update the version and get the result.
	result := db.Collection(versionCollection).FindOneAndUpdate(ctx, bson.M{"name": name}, bson.M{
		"$inc": bson.M{"version": n},
	}, options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After))
	err := result.Err()
	if err == mongo.ErrNoDocuments {
		return 1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("update version error: %w", Error(err))
	}

	// Decode and return.
	var data struct {
		Version int64 `bson:"version"`
	}
	if err := result.Decode(&data); err != nil {
		return 0, fmt.Errorf("decode version error: %w", Error(err))
	}
	return data.Version, nil
}
