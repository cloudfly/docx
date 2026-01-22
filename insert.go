package docx

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type insertData[T any] struct {
	Data     T         `bson:",inline"`
	CreateAt time.Time `bson:"createAt"`
	UpdateAt time.Time `bson:"updateAt"`
	Version  int64     `bson:"version"`
	Id       string    `bson:"_id"`
}

type InsertRequest[T any] struct {
	data    insertData[T]
	options *RequestOption
}

func Insert[T any](ctx context.Context, data T, options ...Option) (*T, error) {
	req := &InsertRequest[T]{
		data: insertData[T]{
			Data: data,
		},
		options: &RequestOption{
			collection: CollectionName(data),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *InsertRequest[T]) do(ctx context.Context) (*T, error) {
	// Init the meta data and ID for resource data.
	version, err := getNewVersion(ctx, r.options.collection, 1)
	if err != nil {
		return nil, fmt.Errorf("get version error: %w", err)
	}

	r.data.Version = version
	r.data.CreateAt = time.Now()
	r.data.UpdateAt = time.Now()
	r.data.Id = bson.NewObjectID().Hex()

	coll := db.Collection(r.options.collection)
	result, err := coll.InsertOne(ctx, r.data)
	if err != nil {
		return nil, fmt.Errorf("insert error: %w", err)
	}

	var data T

	if err = coll.FindOne(ctx, bson.M{"_id": result.InsertedID}).Decode(&data); err != nil {
		return nil, fmt.Errorf("get data error: %w", err)
	}
	return &data, nil
}

type InsertManyRequest[T any] struct {
	options *RequestOption
	data    []insertData[T]
}

func InsertMany[T any](ctx context.Context, data ...T) error {
	req := &InsertManyRequest[T]{
		data: make([]insertData[T], 0, len(data)),
		options: &RequestOption{
			collection: CollectionName(data[0]),
		},
	}
	// Init the meta data and ID for resource data.
	for _, item := range data {
		req.data = append(req.data, insertData[T]{
			Data: item,
		})
	}
	return req.do(ctx)
}

func (r *InsertManyRequest[T]) do(ctx context.Context) error {
	if len(r.data) == 0 {
		return nil
	}
	// Init the meta data and ID for resource data.
	version, err := getNewVersion(ctx, r.options.collection, int64(len(r.data)))
	if err != nil {
		return fmt.Errorf("get version error: %w", err)
	}

	for i := range r.data {
		r.data[i].Version = version - int64(i)
		r.data[i].CreateAt = time.Now()
		r.data[i].UpdateAt = time.Now()
	}

	coll := db.Collection(r.options.collection)
	_, err = coll.InsertMany(ctx, r.data)
	if err != nil {
		return fmt.Errorf("insert error: %w", err)
	}
	return nil
}
