package docx

import (
	"errors"
	"reflect"

	"github.com/cloudfly/protox/utils"
)

const (
	IdKey         = "_id"
	LockExpireKey = "lockExpireAt"
	LockSecretKey = "lockSecret"
	VersionKey    = "version"
	CreateAtKey   = "createAt"
	UpdateAtKey   = "updateAt"
)

type Base = utils.Base
type Index = utils.Index

type Model[T any] interface {
	*T
	GetBase() *Base
}

type collectionRequest struct {
	name string
}

func (r *collectionRequest) From(name string) {
	r.name = name
}

func (r *collectionRequest) Collection() string {
	return r.name
}

var (
	ErrCollectionRequired = errors.New("collection can not be provided, try to set by .From() method")
)

func CollectionName(d any) string {
	if c, ok := d.(interface {
		Collection() string
	}); ok {
		return c.Collection()
	}

	if s, ok := d.(string); ok {
		return s
	}

	var t reflect.Type
	for t = reflect.TypeOf(d); t.Kind() == reflect.Ptr || t.Kind() == reflect.Array || t.Kind() == reflect.Slice; {
		t = t.Elem()
	}

	if t.Kind() == reflect.Struct {
		return t.Name()
	}

	return ""
}
