package docx

import (
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

/*
import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Distinct TODO
func (s *Request) distinct(ctx context.Context) error {
	if len(s.fields) == 0 {
		return fmt.Errorf("field required")
	}
	filter := reviseFilter(s.filter).(bson.M)
	field := s.fields[0]

	log.Ctx(ctx).Info().
		Str("collection", s.collection).Interface("filter", filter).Str("field", field).
		Msg("Distinct the resource")
	if !strings.HasPrefix(field, MetaKey+".") {
		field = DataKey + "." + field
	}
	result := s.coll().Distinct(ctx, field, filter)
	if err := result.Err(); err != nil {
		return Error(result.Err())
	}
	err := result.Decode(s.dest)
	return Error(err)
}

// Lock preforms lock the resource until deadline.
func (r *Request) lock(ctx context.Context, deadline time.Time) error {
	log.Ctx(ctx).Info().Msg("(un)lock the resource")

	res := Document{}
	r.dest = res
	// Find the resource from db.
	err := r.get(ctx)
	if err != nil {
		if deadline.Before(time.Now()) && err == mongo.ErrNoDocuments {
			// 对不存在资源解锁操作，返回成功。
			log.Ctx(ctx).Info().
				Msg("Cannot find document - return")
			return nil
		}
		return Error(err)
	}
	log.Ctx(ctx).Info().
		Str("given secret", r.secret).Str("original secret", res.Meta.LockSecret).
		Interface("deadline", deadline).
		Msg("(un)lock the resource")

	// Check the secret.
	if res.Meta.LockExpireAt >= time.Now().Unix() && res.Meta.LockSecret != r.secret {
		log.Ctx(ctx).Error().
			Str("given secret", r.secret).Str("original secret", res.Meta.LockSecret).
			Msg("Lock again with wrong secret.")
		return ErrResourceLocked
	}

	// Update the lock.
	filter := bson.M{
		IdKey: r.id,
		"$or": []bson.M{
			{
				MetaKey + "." + LockSecretKey: r.secret,
			},
			{
				MetaKey + "." + LockExpireKey: bson.M{
					"$lte": time.Now().Unix(),
				},
			},
		},
	}
	result, err := r.Docx.collection(r.collection).UpdateOne(ctx, filter, bson.M{
		"$set": bson.M{
			MetaKey + "." + LockExpireKey: deadline.Unix(),
			MetaKey + "." + LockSecretKey: r.secret,
		},
	})
	if err != nil {
		return Error(err)
	}
	if result.MatchedCount == 0 {
		return errors.New("lock failed")
	}
	return nil
}
*/

// reviseUpdateData 修订更新用数据。参数如下：
//   - `version`：元信息 `version` 应更新为的值。
//   - `createAt`：元信息 `createAt` 应更新为的值。
func reviseUpdateData(data bson.M, version int64, createAt int64) bson.M {
	dollar := map[string]interface{}{}
	for key := range data {
		// $ 开头的为 mongo 运算符，事先过滤掉。
		if strings.HasPrefix(key, "$") {
			dollar[key] = data[key]
			delete(data, key)
		} else if key == "meta" || key == "id" {
			// id 和 meta 是内置 key, 不允许被更新，直接忽略。
			delete(data, key)
		}
	}
	data = reviseData(data).(bson.M)

	// 设置元信息。
	if version > 0 {
		data[VersionKey] = version
	}
	if createAt > 0 {
		data[CreateAtKey] = createAt
	}
	data[UpdateAtKey] = time.Now().Unix()

	update := bson.M{
		"$set": data,
	}

	// 把 $ 开头的运算符加回去。
	for key, value := range dollar {
		update[key] = reviseData(value)
	}
	return update
}

// 修订 Filter，其中返回值的类型和参数 `filter` 的类型一致。目的是将非关键字的 key （见函数
// `isKeyword`）加上 `resource.DataKey` 标识符。
//
// 示例（使用 JSON 的语法格式，实际上，令本函数支持 `filter` 类型为 `T`，那么 `T` 为类型
// `bson.M`、`bson.D`、`map[string]T`、`[]T` 之一）：
//
//	[{ "_id": "1", "name": "a", "meta.tags": "a.b.c" }]
//
// 假设 `resource.DataKey == "data"`，那么有：
//
//	[{ "_id": "1", "data.name": "a", "meta.tags": "a.b.c" }]
func reviseFilter(filter interface{}) interface{} {
	switch data := filter.(type) {
	case bson.M:
		next := bson.M{}
		for key, value := range data {
			if !isKeyword(key) {
				next[key] = reviseFilter(value)
			} else {
				next[key] = reviseFilter(value)
			}
		}
		return next
	case map[string]interface{}:
		next := map[string]interface{}{}
		for key, value := range data {
			if !isKeyword(key) {
				next[key] = reviseFilter(value)
			} else {
				next[key] = reviseFilter(value)
			}
		}
		return next
	case []interface{}:
		next := []interface{}{}
		for _, value := range data {
			next = append(next, reviseFilter(value))
		}
		return next
	case []map[string]interface{}:
		next := []map[string]interface{}{}
		for _, value := range data {
			next = append(next, reviseFilter(value).(map[string]interface{}))
		}
		return next
	case []bson.M:
		next := []bson.M{}
		for _, value := range data {
			next = append(next, reviseFilter(value).(bson.M))
		}
		return next
	case bson.D:
		next := bson.D{}
		for _, item := range data {
			item := item
			if isKeyword(item.Key) {
				next = append(next, item)
			} else {
				next = append(next, bson.E{Key: item.Key, Value: item.Value})
			}
		}
		return next
	}
	return filter
}

// reviseData 修订数据。
func reviseData(data interface{}) interface{} {
	switch data := data.(type) {
	case bson.M:
		next := bson.M{}
		for key, value := range data {
			if !isKeyword(key) {
				next[key] = value
			} else if strings.HasPrefix(key, "$") {
				next[key] = reviseData(value)
			} else {
				next[key] = value
			}
		}
		return next
	case map[string]interface{}:
		next := map[string]interface{}{}
		for key, value := range data {
			if !isKeyword(key) {
				next[key] = value
			} else if strings.HasPrefix(key, "$") {
				next[key] = reviseData(value)
			} else {
				next[key] = value
			}
		}
		return next
	case []interface{}:
		next := []interface{}{}
		for _, value := range data {
			next = append(next, reviseData(value))
		}
		return next
	case []map[string]interface{}:
		next := []map[string]interface{}{}
		for _, value := range data {
			next = append(next, reviseData(value).(map[string]interface{}))
		}
		return next
	case []bson.M:
		next := []bson.M{}
		for _, value := range data {
			next = append(next, reviseData(value).(bson.M))
		}
		return next
	case bson.D:
		next := bson.D{}
		for _, item := range data {
			item := item
			if !isKeyword(item.Key) {
				next = append(next, bson.E{Key: item.Key, Value: item.Value})
			} else if strings.HasPrefix(item.Key, "$") {
				next = append(next, bson.E{Key: item.Key, Value: reviseData(item.Value)})
			} else {
				next = append(next, item)
			}
		}
		return next
	}
	return data
}

// isKeyword 判断特殊含义的 key：
//   - 以美元符号 `$` 开头。
//   - `_id`：这标识了 MongoDB 文档的唯一标识符。
//   - 以 `meta.` 开头，表示是文档的元信息。
func isKeyword(key string) bool {
	return strings.HasPrefix(key, "$") || key == "_id" || strings.HasPrefix(key, "meta.")
}

func isBuiltinIndex(name string) bool {
	if name == idIndexName {
		return true
	}
	for _, index := range builtinIndexes {
		if name == index.Name {
			return true
		}
	}
	return false
}

func projection(fields []string) bson.M {
	if len(fields) == 0 {
		return nil
	}
	m := make(bson.M)
	for _, f := range fields {
		m["data."+f] = 1
	}
	m["_id"] = 1
	m["meta"] = 1
	return m
}

// parseSort returns the sort from ctx.
func parseSort(data []string) bson.D {
	sort := bson.D{}
	for _, x := range data {
		item := string(x)
		if item == "" {
			continue
		}
		if strings.HasSuffix(item, ":-1") {
			sort = append(sort, bson.E{Key: item[:len(item)-3], Value: -1})
		} else if strings.HasSuffix(item, ":1") {
			sort = append(sort, bson.E{Key: item[:len(item)-2], Value: 1})
		} else {
			sort = append(sort, bson.E{Key: item, Value: 1})
		}
	}
	return sort
}
