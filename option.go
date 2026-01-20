package docx

import "go.mongodb.org/mongo-driver/v2/bson"

type SelectOption interface {
	SetOrderBy([]string)
}

type InsertOption interface {
	SetOrderBy([]string)
}

type RequestOption struct {
	collection string
	dst        any
	filter     any
	page       int64
	pageSize   int64
	orderBy    []string
	fields     []string
	upsert     bool
}

type Option func(*RequestOption)

func Where(filter any) Option {
	return func(r *RequestOption) {
		r.filter = filter
	}
}

func Upsert(upsert bool) Option {
	return func(r *RequestOption) {
		r.upsert = upsert
	}
}

func Page[T ~int](page, pageSize T) Option {
	return func(r *RequestOption) {
		r.page = int64(page)
		r.pageSize = int64(pageSize)
	}
}

func OrderBy(orderBy []string) func(r *RequestOption) {
	return func(r *RequestOption) {
		r.orderBy = orderBy
	}
}

func Fields(fields ...string) Option {
	return func(r *RequestOption) {
		r.fields = fields
	}
}

func ById(id string) Option {
	return func(r *RequestOption) {
		r.filter = bson.M{"_id": id}
	}
}

func Collection(name string) Option {
	return func(r *RequestOption) {
		r.collection = name
	}
}
