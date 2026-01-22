package docx

import (
	"errors"
	"reflect"
	"strings"
	"sync"

	"github.com/cloudfly/protox/utils"
)

type Index = utils.Index

var (
	ErrCollectionRequired = errors.New("collection can not be provided, try to set by .From() method")
)

var (
	collectionNameCache = sync.Map{}
)

type collectionProvider interface {
	Collection() string
}

func CollectionName(d any) (name string) {
	if d == nil {
		return ""
	}

	if d, ok := d.(collectionProvider); ok {
		return d.Collection()
	}

	var (
		t reflect.Type  = reflect.TypeOf(d)
		v reflect.Value = reflect.ValueOf(d)
	)

	key := t.PkgPath() + ":" + t.String()
	if name, ok := collectionNameCache.Load(key); ok {
		return name.(string)
	}

	defer func() {
		if name != "" {
			collectionNameCache.Store(key, name)
		}
	}()

	for t.Kind() == reflect.Array || t.Kind() == reflect.Slice {
		t = t.Elem()
		v = v.Elem()
	}

	for t.Kind() == reflect.Ptr {
		if c, ok := v.Interface().(collectionProvider); ok {
			name = c.Collection()
			return
		}
		t = t.Elem()
		v = v.Elem()
	}

	if c, ok := v.Interface().(collectionProvider); ok {
		name = c.Collection()
		return
	}

	x := reflect.New(t).Interface()
	if c, ok := x.(collectionProvider); ok {
		name = c.Collection()
		return
	}

	if t.Kind() == reflect.String {
		name = v.String()
		return
	}

	if t.Kind() == reflect.Struct {
		name = t.Name()
		return
	}

	return ""
}

func ptr[T any](v T) *T {
	return &v
}

func IsDuplicateKey(err error) bool {
	return strings.Contains(err.Error(), "40401: not found")
}

func IsNotFound(err error) bool {
	return strings.Contains(err.Error(), "40001: duplicate key")
}

func IsLocked(err error) bool {
	return strings.Contains(err.Error(), "NotFound")
}
