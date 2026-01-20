package docx

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type InsertRequest[T any, M Model[T]] struct {
	data    M
	options *RequestOption
}

func Insert[T any, M Model[T]](ctx context.Context, data M, options ...Option) (*T, error) {
	req := &InsertRequest[T, M]{
		data: data,
		options: &RequestOption{
			collection: CollectionName(data),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *InsertRequest[T, M]) do(ctx context.Context) (*T, error) {
	// Init the meta data and ID for resource data.
	version, err := getNewVersion(ctx, r.options.collection, 1)
	if err != nil {
		return nil, fmt.Errorf("get version error: %w", Error(err))
	}

	base := r.data.GetBase()
	base.Version = ptr(version)
	base.CreateAt = ptr(time.Now().UnixMilli())
	base.UpdateAt = ptr(time.Now().UnixMilli())
	base.Id = ptr(bson.NewObjectID().Hex())

	coll := db.Collection(r.options.collection)
	result, err := coll.InsertOne(ctx, r.data)
	if err != nil {
		return nil, fmt.Errorf("insert error: %w", Error(err))
	}

	var data T

	if err = coll.FindOne(ctx, bson.M{"_id": result.InsertedID}).Decode(&data); err != nil {
		return nil, fmt.Errorf("get data error: %w", err)
	}
	return &data, nil
}

type InsertManyRequest[T any, M Model[T]] struct {
	options *RequestOption
	data    []M
}

func InsertMany[T any, M Model[T]](ctx context.Context, data ...M) error {
	req := &InsertManyRequest[T, M]{
		data: data,
		options: &RequestOption{
			collection: CollectionName(data[0]),
		},
	}
	return req.do(ctx)
}

func (r *InsertManyRequest[T, M]) do(ctx context.Context) error {
	if len(r.data) == 0 {
		return nil
	}
	// Init the meta data and ID for resource data.
	version, err := getNewVersion(ctx, r.options.collection, int64(len(r.data)))
	if err != nil {
		return fmt.Errorf("get version error: %w", Error(err))
	}

	timestamp := time.Now().UnixMilli()
	for i := range r.data {
		base := r.data[i].GetBase()
		base.Version = ptr(version - int64(i))
		base.CreateAt = ptr(timestamp)
		base.UpdateAt = ptr(timestamp)
	}
	coll := db.Collection(r.options.collection)
	_, err = coll.InsertMany(ctx, r.data)
	if err != nil {
		return fmt.Errorf("insert error: %w", Error(err))
	}
	return nil
}
