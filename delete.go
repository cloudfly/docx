package docx

import (
	"context"

	"github.com/rs/zerolog/log"
)

type DeleteRequest[T any, M Model[T]] struct {
	filter M
}

func DeleteWhere[T any, M Model[T]](filter M) *DeleteRequest[T, M] {
	req := &DeleteRequest[T, M]{
		filter: filter,
	}
	return req
}

func (r *DeleteRequest[T, M]) Do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.filter).Msg("Deleting resource by filter...")
	collection := collectionName(*r.filter)
	// 删除 really.
	_, err := Collection(collection).DeleteOne(ctx, r.filter)
	if err != nil {
		return err
	}
	return nil
}
