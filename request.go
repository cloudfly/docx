package docx

import (
	"strings"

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

// isKeyword 判断特殊含义的 key：
//   - 以美元符号 `$` 开头。
//   - `_id`：这标识了 MongoDB 文档的唯一标识符。
//   - 以 `meta.` 开头，表示是文档的元信息。
func isKeyword(key string) bool {
	return strings.HasPrefix(key, "$") || key == "_id" || strings.HasPrefix(key, "meta.")
}

// buildSort returns the sort from ctx.
func buildSort(data []string) bson.D {
	sort := bson.D{}
	for _, item := range data {
		if item == "" {
			continue
		}
		if strings.HasPrefix(item, "-") {
			sort = append(sort, bson.E{Key: item[1:], Value: -1})
		} else {
			sort = append(sort, bson.E{Key: item, Value: 1})
		}
	}
	return sort
}
