package docx

import (
	"context"
	"fmt"
	"reflect"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type SelectRequest struct {
	options *RequestOption
}

// SelectWhere create a select request, which is used to select data from mongodb server, and decode into the dst.
func SelectWhere[T any](ctx context.Context, filter any, dst *[]*T, opts ...Option) error {
	req := &SelectRequest{
		options: &RequestOption{
			dst:        dst,
			filter:     filter,
			page:       1,
			pageSize:   10,
			collection: CollectionName(reflect.New(reflect.TypeOf(dst).Elem().Elem())),
		},
	}
	for _, opt := range opts {
		opt(req.options)
	}

	return req.do(ctx)
}

func (r *SelectRequest) do(ctx context.Context) error {
	filter, err := buildFilter(r.options.filter)
	if err != nil {
		return fmt.Errorf("build filter error: %w", err)
	}
	sort := buildSort(r.options.orderBy)

	skip, limit := (r.options.page-1)*r.options.pageSize, r.options.pageSize
	if skip < 0 {
		skip = 0
	}
	if limit <= 0 {
		limit = 10
	}

	opt := options.Find().
		SetSort(sort).SetLimit(limit).SetSkip(skip).SetProjection(r.options.fields)
	log.Ctx(ctx).Debug().
		Str("collection", r.options.collection).
		Interface("filter", filter).Interface("sort", sort).Int64("limit", limit).Int64("skip", skip).
		Msg("Finding the resource")

	cursor, err := db.Collection(r.options.collection).Find(ctx, filter, opt)
	if err != nil {
		return err
	}
	if cursor.Err() != nil {
		return cursor.Err()
	}
	defer cursor.Close(ctx)

	if err = cursor.All(ctx, r.options.dst); err != nil {
		return err
	}
	return nil
}

type GetRequest struct {
	options *RequestOption
}

func GetWhere[T any](ctx context.Context, filter any, dst *T, opts ...Option) error {
	req := &GetRequest{
		options: &RequestOption{
			dst:        dst,
			filter:     filter,
			collection: CollectionName(dst),
		},
	}
	for _, opt := range opts {
		opt(req.options)
	}
	return req.do(ctx)
}

func GetById[T any](ctx context.Context, id string, dst *T, opts ...Option) error {
	req := &GetRequest{
		options: &RequestOption{
			dst:        dst,
			collection: CollectionName(dst),
			filter:     bson.M{"_id": id},
		},
	}
	for _, opt := range opts {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *GetRequest) do(ctx context.Context) error {

	filter, err := buildFilter(r.options.filter)
	if err != nil {
		return fmt.Errorf("build filter error: %w", err)
	}
	// Find the data.
	log.Ctx(ctx).Debug().Str("collection", r.options.collection).Interface("filter", filter).Msg("Finding one resource by ID...")
	findOneOption := options.FindOne()
	if len(r.options.fields) > 0 {
		findOneOption.SetProjection(r.options.fields)
	}

	result := db.Collection(r.options.collection).FindOne(ctx, filter, findOneOption)
	if err := result.Err(); err != nil {
		return fmt.Errorf("find the resource by id: %w", err)
	}

	// Decode to result.
	if err := result.Decode(r.options.dst); err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	return nil
}

type CountRequest struct {
	dst     map[string]int
	options *RequestOption
}

func Count(ctx context.Context, dst map[string]int, opts ...Option) *CountRequest {
	req := &CountRequest{
		dst:     dst,
		options: &RequestOption{},
	}
	for _, opt := range opts {
		opt(req.options)
	}
	return req
}

func (r *CountRequest) Do(ctx context.Context) error {
	if r.options.collection == "" {
		return fmt.Errorf("collection is empty, please call Count() with Collection(xxx) argument")
	}

	var pipeline []bson.M
	filter, err := buildFilter(r.options.filter)
	if err != nil {
		return fmt.Errorf("build filter error: %w", err)
	}
	pipeline = append(pipeline, bson.M{"$match": filter})
	if len(r.options.groupBy) > 0 {
		pipeline = append(
			pipeline,
			bson.M{"$group": bson.M{"_id": "$" + r.options.groupBy, "count": bson.M{"$sum": 1}}},
		)
	} else {
		pipeline = append(pipeline, bson.M{"$group": bson.M{"_id": nil, "count": bson.M{"$sum": 1}}})
	}

	log.Ctx(ctx).Debug().
		Str("collection", r.options.collection).Interface("pipeline", pipeline).
		Msg("Counting the resource.")
	cursor, err := db.Collection(r.options.collection).Aggregate(ctx, pipeline)
	if err != nil {
		return fmt.Errorf("aggregate error: %w", err)
	}
	if err := cursor.All(ctx, r.dst); err != nil {
		return fmt.Errorf("cursor decode error: %w", err)
	}
	return err
}
