package docx

import (
	"context"
	"fmt"
	"reflect"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type SelectRequest[T any, M Model[T]] struct {
	dst      *[]T
	filter   any
	page     int64
	pageSize int64
	orderBy  []string
	fields   []string
}

func SelectInto[T any, M Model[T]](dst *[]T) *SelectRequest[T, M] {
	req := &SelectRequest[T, M]{
		dst: dst,
	}
	return req
}

func (r *SelectRequest[T, M]) Where(filter any) *SelectRequest[T, M] {
	r.filter = filter
	return r
}

func (r *SelectRequest[T, M]) Page(page int64) *SelectRequest[T, M] {
	r.page = page
	return r
}

func (r *SelectRequest[T, M]) PageSize(pageSize int64) *SelectRequest[T, M] {
	r.pageSize = pageSize
	return r
}

func (r *SelectRequest[T, M]) OrderBy(orderBy []string) *SelectRequest[T, M] {
	r.orderBy = orderBy
	return r
}
func (r *SelectRequest[T, M]) Fields(fields []string) *SelectRequest[T, M] {
	r.fields = fields
	return r
}

func (r *SelectRequest[T, M]) Do(ctx context.Context) error {
	collectionName := collectionName(reflect.New(reflect.TypeOf(r.dst).Elem()).Interface())

	filter := reviseFilter(r.filter)
	sort := reviseFilter(parseSort(r.orderBy))
	skip := (r.page - 1) * r.pageSize
	if skip < 0 {
		skip = 0
	}

	opt := options.Find().
		SetSort(sort).SetLimit(r.pageSize).SetSkip(skip).SetProjection(projection(r.fields))
	log.Ctx(ctx).Debug().
		Str("collection", collectionName).
		Interface("filter", filter).Interface("sort", sort).Int64("limit", r.pageSize).Int64("skip", skip).
		Msg("Finding the resource")
	coll := Collection(collectionName)
	cursor, err := coll.Find(ctx, filter, opt)
	if err != nil {
		return err
	}
	if cursor.Err() != nil {
		return cursor.Err()
	}
	defer cursor.Close(ctx)

	if err = cursor.All(ctx, r.dst); err != nil {
		return err
	}

	return nil
}

type GetRequest[T any, M Model[T]] struct {
	dst    *T
	filter any
	fields []string
	id     string
}

func GetInto[T any, M Model[T]](dst *T) *GetRequest[T, M] {
	req := &GetRequest[T, M]{
		dst: dst,
	}
	return req
}

func (r *GetRequest[T, M]) Where(filter any) *GetRequest[T, M] {
	r.filter = filter
	return r
}

func (r *GetRequest[T, M]) ById(id string) *GetRequest[T, M] {
	r.id = id
	return r
}

func (r *GetRequest[T, M]) Fields(fields ...string) *GetRequest[T, M] {
	r.fields = fields
	return r
}
func (r *GetRequest[T, M]) Do(ctx context.Context) error {
	collectionName := collectionName(reflect.New(reflect.TypeOf(r.dst).Elem()).Interface())
	coll := Collection(collectionName)
	// Find the data.
	log.Ctx(ctx).Debug().Str("collection", collectionName).Msg("Finding one resource by ID...")
	findOneOption := options.FindOne().SetProjection(projection(r.fields))

	var result *mongo.SingleResult
	if r.id != "" {
		result = coll.FindOne(ctx, bson.M{"_id": r.id}, findOneOption)
	} else if r.filter != nil {
		result = coll.FindOne(ctx, r.filter, findOneOption)
	} else {
		result = coll.FindOne(ctx, nil, findOneOption)
	}
	if err := result.Err(); err != nil {
		return fmt.Errorf("find the resource by its ID: %w", Error(err))
	}

	// Decode to result.
	if err := result.Decode(r.dst); err != nil {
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
