package docx

import (
	"context"
	"fmt"
	"reflect"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type UpdateRequest struct {
	data    any
	options *RequestOption
}

func Update(data any, options ...Option) *UpdateRequest {
	req := &UpdateRequest{
		data: data,
		options: &RequestOption{
			collection: CollectionName(reflect.New(reflect.TypeOf(data)).Interface()),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req
}

func (r *UpdateRequest) Do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Interface("data", r.data).Msg("Updating documents")
	data := bson.M{"$set": r.data}
	_, err := db.Collection(r.options.collection).UpdateMany(ctx, r.options.filter, data, options.Update().SetUpsert(r.options.upsert))
	if err != nil {
		return fmt.Errorf("update many error: %w", err)
	}
	return nil
}
