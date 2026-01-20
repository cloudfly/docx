package docx

import (
	"context"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type DeleteRequest struct {
	options *RequestOption
}

func DeleteWhere(ctx context.Context, filter any) error {
	req := &DeleteRequest{
		options: &RequestOption{
			collection: CollectionName(filter),
			filter:     filter,
		},
	}
	return req.do(ctx)
}

func DeleteById(ctx context.Context, id string) error {
	req := &DeleteRequest{
		options: &RequestOption{
			filter: bson.M{"_id": id},
		},
	}
	return req.do(ctx)
}

func (r *DeleteRequest) do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Str("collection", r.options.collection).Msg("Deleting resource by filter...")
	_, err := db.Collection(r.options.collection).DeleteOne(ctx, r.options.filter)
	if err != nil {
		return err
	}
	return nil
}
