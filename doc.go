package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/rs/zerolog/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// DocHandler routes requests to specific action handlers based on the URL path.
// The expected URL format is /{collection}/{action}.
func DocHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 2 {
		http.Error(w, "Invalid URL format. Expected /{collection}/{action}", http.StatusBadRequest)
		return
	}

	var (
		collection, action = parts[len(parts)-2], parts[len(parts)-1]
		result             interface{}
		err                error
		ctx                = log.Logger.With().Str("collection", collection).Logger().WithContext(r.Context())
	)

	defer r.Body.Close()

	switch action {
	case "insertOne":
		var doc map[string]interface{}
		if err = json.NewDecoder(r.Body).Decode(&doc); err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for document", http.StatusBadRequest)
			return
		}
		result, err = handleInsertOne(ctx, collection, doc)
	case "insertMany":
		result, err = handleInsertMany(ctx, collection, r.Body)
	case "findOne":
		req, err := decodeRequest[FindOneRequest](r)
		if err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for find request", http.StatusBadRequest)
			return
		}
		result, err = handleFindOne(ctx, collection, req)
	case "find":
		req, err := decodeRequest[FindRequest](r)
		if err != nil { // Allow empty body for find
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for find request", http.StatusBadRequest)
			return
		}
		result, err = handleFind(ctx, collection, req)
	case "updateOne", "updateMany":
		req, err := decodeRequest[UpdateRequest](r)
		if err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for update request", http.StatusBadRequest)
			return
		}
		if action == "updateOne" {
			result, err = handleUpdateOne(ctx, collection, req)
		} else {
			result, err = handleUpdateMany(ctx, collection, req)
		}
	case "deleteOne": // Note: deleteMany is not implemented for safety, but can be added.
		req, err := decodeRequest[DeleteRequest](r)
		if err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for delete request", http.StatusBadRequest)
			return
		}
		result, err = handleDeleteOne(ctx, collection, req)
	case "deleteMany": // Note: deleteMany is not implemented for safety, but can be added.
		req, err := decodeRequest[DeleteRequest](r)
		if err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for delete request", http.StatusBadRequest)
			return
		}
		result, err = handleDeleteMany(ctx, collection, req)
	case "aggregate":
		var pipeline []interface{}
		if err = json.NewDecoder(r.Body).Decode(&pipeline); err != nil {
			log.Ctx(ctx).Error().Err(err).Msg("Invalid JSON")
			http.Error(w, "Invalid JSON body for pipeline", http.StatusBadRequest)
			return
		}
		result, err = handleAggregate(ctx, collection, pipeline)
	default:
		http.Error(w, "Unknown or unsupported action: "+action, http.StatusBadRequest)
		return
	}

	if err != nil {
		http.Error(w, "Action failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		http.Error(w, "Failed to encode response", http.StatusInternalServerError)
	}
}

func handleFindOne(ctx context.Context, collection string, req *FindOneRequest) (interface{}, error) {
	var (
		coll   = db.Collection(collection)
		opts   = options.FindOne().SetProjection(req.Projection)
		filter = req.Filter
	)
	if filter == nil {
		filter = bson.M{}
	}

	log.Ctx(ctx).Info().Any("filter", filter).Any("req", req).Msgf("Executing findOne")
	var result bson.M
	err := coll.FindOne(ctx, filter, opts).Decode(&result)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return map[string]interface{}{"document": nil}, nil
		}
		return nil, err
	}
	return map[string]interface{}{"document": result}, nil
}

func handleFind(ctx context.Context, collection string, req *FindRequest) (interface{}, error) {
	var (
		coll   = db.Collection(collection)
		opts   = options.Find()
		filter = req.Filter
	)

	if filter == nil {
		filter = bson.M{}
	}
	if len(req.Projection) > 0 {
		opts.SetProjection(req.Projection)
	}
	if req.Limit > 0 {
		opts.SetLimit(req.Limit)
	}
	if req.Skip > 0 {
		opts.SetSkip(req.Skip)
	}
	if len(req.Sort) > 0 {
		opts.SetSort(req.Sort)
	}

	log.Ctx(ctx).Info().Any("filter", filter).Any("req", req).Msgf("Executing find")
	cursor, err := coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var results []bson.M
	if err = cursor.All(ctx, &results); err != nil {
		return nil, err
	}
	if results == nil {
		results = []bson.M{}
	}
	return map[string]interface{}{"documents": results}, nil
}

func handleInsertOne(ctx context.Context, collection string, document map[string]interface{}) (interface{}, error) {
	coll := db.Collection(collection)
	delete(document, "_id")
	log.Ctx(ctx).Info().Any("document", document).Msgf("Executing insertOne")
	res, err := coll.InsertOne(ctx, document)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"insertedId": res.InsertedID}, nil
}

func handleInsertMany(ctx context.Context, collection string, body io.Reader) (interface{}, error) {
	coll := db.Collection(collection)
	var documents []interface{}
	decoder := json.NewDecoder(body)
	for {
		var doc map[string]interface{}
		if err := decoder.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		documents = append(documents, doc)
	}

	if len(documents) == 0 {
		return map[string]interface{}{"insertedIds": []interface{}{}}, nil
	}

	log.Ctx(ctx).Info().Int("documents", len(documents)).Msgf("Executing insertMany")
	res, err := coll.InsertMany(ctx, documents)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"insertedIds": res.InsertedIDs}, nil
}

func handleUpdateOne(ctx context.Context, collection string, req *UpdateRequest) (interface{}, error) {
	if len(req.Patch) == 0 {
		return map[string]interface{}{
			"matchedCount":  0,
			"modifiedCount": 0,
		}, nil
	}

	var (
		coll   = db.Collection(collection)
		opts   = options.UpdateOne().SetUpsert(req.Upsert)
		filter = req.Filter
	)
	if filter == nil {
		filter = bson.M{}
	}

	log.Ctx(ctx).Info().Any("filter", filter).Any("patch", req.Patch).Bool("upsert", req.Upsert).Msgf("Executing updateOne")
	res, err := coll.UpdateOne(ctx, filter, req.Patch, opts)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"matchedCount":  res.MatchedCount,
		"modifiedCount": res.ModifiedCount,
		"upsertedId":    res.UpsertedID,
	}, nil
}

func handleUpdateMany(ctx context.Context, collection string, req *UpdateRequest) (interface{}, error) {
	if len(req.Patch) == 0 {
		return map[string]interface{}{
			"matchedCount":  0,
			"modifiedCount": 0,
		}, nil
	}

	var (
		coll   = db.Collection(collection)
		opts   = options.UpdateMany().SetUpsert(req.Upsert)
		filter = req.Filter
	)
	if filter == nil {
		filter = bson.M{}
	}

	log.Ctx(ctx).Info().Any("filter", filter).Any("patch", req.Patch).Bool("upsert", req.Upsert).Msgf("Execute updateMany")
	res, err := coll.UpdateMany(ctx, filter, req.Patch, opts)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"matchedCount":  res.MatchedCount,
		"modifiedCount": res.ModifiedCount,
		"upsertedId":    res.UpsertedID,
	}, nil
}

func handleDeleteOne(ctx context.Context, collection string, req *DeleteRequest) (interface{}, error) {
	if req.Filter == nil {
		return nil, fmt.Errorf("filter is required")
	}
	log.Ctx(ctx).Info().Any("filter", req.Filter).Msgf("Execute deleteOne")
	res, err := db.Collection(collection).DeleteOne(ctx, req.Filter)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"deletedCount": res.DeletedCount}, nil
}

func handleDeleteMany(ctx context.Context, collection string, req *DeleteRequest) (interface{}, error) {
	if req.Filter == nil {
		return nil, fmt.Errorf("filter is required")
	}
	log.Ctx(ctx).Info().Any("filter", req.Filter).Msgf("Execute deleteMany")
	res, err := db.Collection(collection).DeleteMany(ctx, req.Filter)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"deletedCount": res.DeletedCount}, nil
}

func handleAggregate(ctx context.Context, collection string, pipeline []interface{}) (interface{}, error) {
	coll := db.Collection(collection)
	log.Ctx(ctx).Info().Any("pipeline", pipeline).Msgf("Execute aggregating")
	cursor, err := coll.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var results []bson.M
	if err = cursor.All(ctx, &results); err != nil {
		return nil, err
	}
	if results == nil {
		results = []bson.M{}
	}
	return map[string]interface{}{"documents": results}, nil
}
