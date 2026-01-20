package docx

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type UpdateRequest[T any, M Model[T]] struct {
	data    M
	options *RequestOption
}

func UpdateWhere[T any, M Model[T]](ctx context.Context, filter any, patch M, options ...Option) error {
	req := &UpdateRequest[T, M]{
		data: patch,
		options: &RequestOption{
			filter:     filter,
			collection: CollectionName(patch),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}

	return req.do(ctx)
}

func UpdateById[T any, M Model[T]](ctx context.Context, id string, patch M, options ...Option) error {
	req := &UpdateRequest[T, M]{
		data: patch,
		options: &RequestOption{
			filter:     bson.M{"_id": id},
			collection: CollectionName(patch),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *UpdateRequest[T, M]) do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Interface("data", r.data).Msg("Updating documents")
	base := r.data.GetBase()

	base.Id = nil
	base.LockSecret = nil
	base.LockExpireAt = nil
	base.Version = nil
	base.CreateAt = nil
	base.UpdateAt = ptr(time.Now().UnixMilli())

	data := bson.M{
		"$set": r.data,
		"$inc": bson.M{"version": 1},
	}
	_, err := db.Collection(r.options.collection).UpdateMany(ctx, r.options.filter, data, options.Update().SetUpsert(r.options.upsert))
	if err != nil {
		return fmt.Errorf("update many error: %w", err)
	}
	return nil
}
