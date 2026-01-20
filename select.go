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
			collection: CollectionName(reflect.New(reflect.TypeOf(dst).Elem().Elem())),
		},
	}
	for _, opt := range opts {
		opt(req.options)
	}

	return req.do(ctx)
}

func (r *SelectRequest) do(ctx context.Context) error {
	filter := reviseFilter(r.options.filter)
	sort := reviseFilter(parseSort(r.options.orderBy))
	skip := (r.options.page - 1) * r.options.pageSize
	if skip < 0 {
		skip = 0
	}

	opt := options.Find().
		SetSort(sort).SetLimit(r.options.pageSize).SetSkip(skip).SetProjection(projection(r.options.fields))
	log.Ctx(ctx).Debug().
		Str("collection", r.options.collection).
		Interface("filter", filter).Interface("sort", sort).Int64("limit", r.options.pageSize).Int64("skip", skip).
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

func Get[T any](ctx context.Context, dst *T, opts ...Option) error {
	req := &GetRequest{
		options: &RequestOption{
			dst:        dst,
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
	// Find the data.
	log.Ctx(ctx).Debug().Str("collection", r.options.collection).Msg("Finding one resource by ID...")
	findOneOption := options.FindOne().SetProjection(projection(r.options.fields))

	result := db.Collection(r.options.collection).FindOne(ctx, r.options.filter, findOneOption)
	if err := result.Err(); err != nil {
		return fmt.Errorf("find the resource by id: %w", Error(err))
	}

	// Decode to result.
	if err := result.Decode(r.options.dst); err != nil {
		return fmt.Errorf("decode: %w", Error(err))
	}
	return nil
}

/*
type CountRequest[T Structure] struct {
	dst     *T
	filter  any
	groupBy []string
}

func Count[T Structure]() *GetRequest[T] {
	req := &GetRequest[T]{
		dst: dst,
	}
	return req
}

func (r *CountRequest[T]) Where(filter any) *CountRequest[T] {
	r.filter = filter
	return r
}

func (r *CountRequest[T]) GroupBy(groupBy ...string) *CountRequest[T] {
	r.groupBy = groupBy
	return r
}

func (r *CountRequest[T]) Do(ctx context.Context) error {
	var pipeline []bson.M
	filter := reviseFilter(r.filter)
	pipeline = append(pipeline, bson.M{"$match": filter})
	if len(r.groupBy) > 0 {
		pipeline = append(
			pipeline,
			bson.M{"$group": bson.M{"_id": "$" + DataKey + "." + r.groupBy[0], "count": bson.M{"$sum": 1}}},
		)
	} else {
		pipeline = append(pipeline, bson.M{"$group": bson.M{"_id": nil, "count": bson.M{"$sum": 1}}})
	}

	collectionName := collectionFromModel(reflect.New(reflect.TypeOf(r.dst).Elem()).Interface())
	coll := Default.collection(collectionName)

	log.Ctx(ctx).Debug().
		Str("collection", collectionName).Interface("pipeline", pipeline).
		Msg("Counting the resource.")
	cursor, err := coll.Aggregate(ctx, pipeline)
	if err != nil {
		return fmt.Errorf("aggregate error: %w", Error(err))
	}
	if err := cursor.All(ctx, s.dest); err != nil {
		return fmt.Errorf("cursor decode error: %w", err)
	}
	return Error(err)
}

*/
