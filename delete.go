package docx

import (
	"context"
	"reflect"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type DeleteRequest struct {
	options *RequestOption
}

func DeleteWhere(filter any) *DeleteRequest {
	req := &DeleteRequest{
		options: &RequestOption{
			collection: CollectionName(reflect.New(reflect.TypeOf(filter)).Interface()),
			filter:     filter,
		},
	}
	return req
}

func DeleteById(id string) *DeleteRequest {
	req := &DeleteRequest{
		options: &RequestOption{
			filter: bson.M{"_id": id},
		},
	}
	return req
}

func (r *DeleteRequest) Do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Str("collection", r.options.collection).Msg("Deleting resource by filter...")
	_, err := db.Collection(r.options.collection).DeleteOne(ctx, r.options.filter)
	if err != nil {
		return err
	}
	return nil
}
