package docx

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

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
