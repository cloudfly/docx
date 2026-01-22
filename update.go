package docx

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	UpdateTimeField = "updateAt"
	CreateTimeField = "createAt"
	VersionField    = "version"
)

type UpdateRequest[T any] struct {
	data    T
	options *RequestOption
}

func UpdateWhere[T any](ctx context.Context, filter any, patch T, options ...Option) error {
	req := &UpdateRequest[T]{
		data: patch,
		options: &RequestOption{
			filter:     filter,
			collection: CollectionName(patch),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}

	return req.do(ctx)
}

func UpdateById[T any](ctx context.Context, id string, patch T, options ...Option) error {
	req := &UpdateRequest[T]{
		data: patch,
		options: &RequestOption{
			filter:     bson.M{"_id": id},
			collection: CollectionName(patch),
		},
	}
	for _, opt := range options {
		opt(req.options)
	}
	return req.do(ctx)
}

func (r *UpdateRequest[T]) do(ctx context.Context) error {
	log.Ctx(ctx).Debug().Interface("filter", r.options.filter).Interface("data", r.data).Msg("Updating documents")
	filter, err := buildFilter(r.options.filter)
	if err != nil {
		return fmt.Errorf("build filter error: %w", err)
	}

	patch, err := buildPatch(r.data)
	if err != nil {
		return fmt.Errorf("build patch error: %w", err)
	}

	if len(patch) == 0 { // nothing to update
		return nil
	}

	if x, ok := patch["$currentDate"]; ok {
		x.(bson.M)[UpdateTimeField] = bson.M{"$type": "timestamp"}
	} else {
		patch["$currentDate"] = bson.M{UpdateTimeField: bson.M{"$type": "timestamp"}}
	}

	if inc, ok := patch["$inc"]; ok {
		inc.(bson.M)[VersionField] = 1
	} else {
		patch["$inc"] = bson.M{VersionField: 1}
	}

	if _, err = db.Collection(r.options.collection).UpdateMany(ctx, filter, patch, options.Update().SetUpsert(r.options.upsert)); err != nil {
		return fmt.Errorf("update many error: %w", err)
	}
	return nil
}

func buildFilter(filter any) (bson.M, error) {
	if filter == nil {
		return bson.M{}, nil
	}
	if m, ok := filter.(bson.M); ok {
		return m, nil
	}

	v := reflect.ValueOf(filter)
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return bson.M{}, nil
		}
		v = v.Elem()
	}

	if v.Kind() != reflect.Struct {
		return nil, fmt.Errorf("filter must be a struct, but got %T", filter)
	}

	return buildFilterRecursive(v, "")
}

func buildFilterRecursive(v reflect.Value, prefix string) (bson.M, error) {
	result := bson.M{}
	t := v.Type()

	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		value := v.Field(i)

		fieldName, _ := getBsonFieldName(field)
		if fieldName == "" {
			continue
		}

		fullFieldName := fieldName
		if prefix != "" {
			fullFieldName = prefix + "." + fieldName
		}

		filterTag := field.Tag.Get("filter")

		if field.Type.Kind() == reflect.Ptr && !value.IsNil() && value.Elem().Kind() == reflect.Struct && filterTag == "" {
			nestedResult, err := buildFilterRecursive(value.Elem(), fullFieldName)
			if err != nil {
				return nil, err
			}
			for k, v := range nestedResult {
				result[k] = v
			}
			continue
		}

		if field.Type.Kind() != reflect.Pointer || value.IsNil() {
			continue
		}

		if filterTag == "-" {
			continue
		}

		operator := "is"
		if filterTag != "" {
			if strings.Contains(filterTag, ":") {
				return nil, fmt.Errorf("filter tag should only contain the operator, not field name. Invalid tag on field %s: %s", field.Name, filterTag)
			}
			operator = filterTag
		}

		elemValue := value.Elem()

		switch operator {
		case "is":
			result[fullFieldName] = elemValue.Interface()
		case "isnot":
			result[fullFieldName] = bson.M{"$ne": elemValue.Interface()}
		case "in", "notin":
			if elemValue.Kind() != reflect.Slice {
				return nil, fmt.Errorf("field %s with operator '%s' must be a slice", field.Name, operator)
			}
			op := "$in"
			if operator == "notin" {
				op = "$nin"
			}
			result[fullFieldName] = bson.M{op: elemValue.Interface()}
		case "match":
			if elemValue.Kind() != reflect.String {
				return nil, fmt.Errorf("field %s with operator 'like' must be a string", field.Name)
			}
			result[fullFieldName] = bson.M{"$regex": elemValue.Interface()}
		case "contain":
			if elemValue.Kind() != reflect.Slice {
				return nil, fmt.Errorf("field %s with operator 'contain' must be a slice", field.Name)
			}
			result[fullFieldName] = bson.M{"$all": elemValue.Interface()}
		case "notcontain":
			if elemValue.Kind() != reflect.Slice {
				return nil, fmt.Errorf("field %s with operator 'notcontain' must be a slice", field.Name)
			}
			result[fullFieldName] = bson.M{"$not": bson.M{"$all": elemValue.Interface()}}
		default:
			return nil, fmt.Errorf("unsupported filter operator: '%s'", operator)
		}
	}
	return result, nil
}

func buildPatch(patch any) (bson.M, error) {
	result := bson.M{}
	v := reflect.ValueOf(patch)

	if err := buildPatchRecursive(v, "", result); err != nil {
		return nil, err
	}

	for op, fields := range result {
		if len(fields.(bson.M)) == 0 {
			delete(result, op)
		}
	}

	return result, nil
}

func buildPatchRecursive(v reflect.Value, prefix string, result bson.M) error {
	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}

	if v.Kind() != reflect.Struct {
		return nil
	}

	t := v.Type()

	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		value := v.Field(i)

		fieldName, isInline := getBsonFieldName(field)
		if fieldName == "" {
			continue
		}

		isPtr := value.Kind() == reflect.Ptr
		if isPtr && value.IsNil() {
			continue
		}

		if !isPtr && !field.Anonymous && value.IsZero() {
			continue
		}

		if value.Kind() == reflect.Struct {
			if _, ok := value.Interface().(time.Time); !ok {
				nextPrefix := prefix
				if !isInline {
					if nextPrefix == "" {
						nextPrefix = fieldName
					} else {
						nextPrefix = prefix + "." + fieldName
					}
				}
				if err := buildPatchRecursive(value, nextPrefix, result); err != nil {
					return err
				}
				continue
			}
		}

		if isInline {
			continue
		}

		patchTag := field.Tag.Get("patch")
		operator := "$set"
		if patchTag != "" {
			operator = "$" + patchTag
		}

		fullFieldName := fieldName
		if prefix != "" {
			fullFieldName = prefix + "." + fieldName
		}

		if _, ok := result[operator]; !ok {
			result[operator] = bson.M{}
		}

		if isPtr {
			result[operator].(bson.M)[fullFieldName] = value.Elem().Interface()
		} else {
			result[operator].(bson.M)[fullFieldName] = value.Interface()
		}
	}
	return nil
}

func getBsonFieldName(field reflect.StructField) (name string, inline bool) {
	if !field.IsExported() {
		return "", false
	}

	bsonTag := field.Tag.Get("bson")
	if bsonTag == "-" {
		return "", false
	}

	bsonParts := strings.Split(bsonTag, ",")
	name = bsonParts[0]
	for _, part := range bsonParts[1:] {
		if part == "inline" {
			inline = true
			break
		}
	}
	if name == "" {
		name = field.Name
	}
	return
}
