package docx

import (
	"context"
	"fmt"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type UpdateRequest[T any, M Model[T]] struct {
	data   *T
	filter any
	upsert bool
}

func Update[T any, M Model[T]](data *T) *UpdateRequest[T, M] {
	req := &UpdateRequest[T, M]{
		data: data,
	}
	return req
}

func (r *UpdateRequest[T, M]) Upsert(upsert bool) *UpdateRequest[T, M] {
	r.upsert = upsert
	return r
}

func (r *UpdateRequest[T, M]) Filter(filter any) *UpdateRequest[T, M] {
	r.filter = filter
	return r
}

func (r *UpdateRequest[T, M]) Do(ctx context.Context) error {
	collectionName := collectionName(r.data)
	coll := Collection(collectionName)
	log.Ctx(ctx).Debug().Interface("filter", r.filter).Interface("data", r.data).Msg("Updating documents")
	_, err := coll.UpdateMany(ctx, r.filter, r.data, options.Update().SetUpsert(r.upsert))
	if err != nil {
		return fmt.Errorf("update many error: %w", err)
	}
	return nil
}
