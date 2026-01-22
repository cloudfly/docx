package docx

import (
	"context"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type DeleteRequest struct {
	options *RequestOption
}

func DeleteWhere(ctx context.Context, filter any, options ...Option) error {
	req := &DeleteRequest{
		options: &RequestOption{
			collection: CollectionName(filter),
			filter:     filter,
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func DeleteById(ctx context.Context, id string, options ...Option) error {
	req := &DeleteRequest{
		options: &RequestOption{
			filter: bson.M{"_id": id},
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *DeleteRequest) do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Str("collection", r.options.collection).Msg("Deleting resource by filter...")
	filter, err := buildFilter(r.options.filter)
	if err != nil {
		return err
	}
	_, err = db.Collection(r.options.collection).DeleteOne(ctx, filter)
	if err != nil {
		return err
	}
	return nil
}
