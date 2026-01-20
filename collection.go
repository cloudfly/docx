package docx

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
)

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
