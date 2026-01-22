package docx

import (
	"context"
	"flag"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type TestData struct {
	Id       string    `bson:"_id,omitempty"`
	Name     string    `bson:"name"`
	Age      int       `bson:"age"`
	Version  int64     `bson:"version,omitempty"`
	CreateAt time.Time `protobuf:"varint,6,opt,name=createAt,proto3,oneof" json:"createAt" bson:"createAt,omitempty"`
	UpdateAt time.Time `protobuf:"varint,7,opt,name=updateAt,proto3,oneof" json:"updateAt" bson:"updateAt,omitempty"`
}

func (td *TestData) Collection() string {
	return "test_data"
}

type TestDataFilter struct {
	Id *string `bson:"_id,omitempty"`
}

func (td *TestDataFilter) Collection() string {
	return "test_data"
}

func TestCRUD(t *testing.T) {
	zerolog.SetGlobalLevel(zerolog.DebugLevel)
	flag.Set("docx.mongo.uri", "mongodb://127.0.0.1:27017/docx_test")

	err := Connect()
	require.NoError(t, err)

	ctx := log.Logger.WithContext(context.Background())
	var createdData *TestData

	t.Run("Create", func(t *testing.T) {
		data := TestData{
			Name: "test-user",
			Age:  18,
		}
		inserted, err := Insert(ctx, data)
		assert.NoError(t, err)
		assert.NotNil(t, inserted)
		assert.NotEmpty(t, inserted.Id)
		assert.Equal(t, "test-user", inserted.Name)
		createdData = inserted
	})

	require.NotNil(t, createdData)

	var version int64
	t.Run("Read", func(t *testing.T) {
		var found TestData
		err := GetById(ctx, createdData.Id, &found)
		assert.NoError(t, err)
		assert.Equal(t, createdData.Id, found.Id)
		assert.Equal(t, "test-user", found.Name)
		assert.Equal(t, 18, found.Age)
		t.Log("CreateTime:", found.CreateAt)
		t.Log("UpdateTime:", found.UpdateAt)
		version = found.Version
	})

	t.Run("Update", func(t *testing.T) {
		updateData := &TestData{
			Age: 25,
		}
		err := UpdateById(ctx, createdData.Id, updateData)
		assert.NoError(t, err)

		var updated TestData
		err = GetById(ctx, createdData.Id, &updated)
		assert.NoError(t, err)
		assert.Equal(t, 25, updated.Age)
		assert.Equal(t, version+1, updated.Version)

		t.Log("CreateTime:", updated.CreateAt)
		t.Log("UpdateTime:", updated.UpdateAt)
	})

	t.Run("Delete", func(t *testing.T) {
		filter := TestDataFilter{}
		filter.Id = &createdData.Id
		err := DeleteWhere(ctx, &filter)
		assert.NoError(t, err)

		var deleted TestData
		err = GetById(ctx, createdData.Id, &deleted)
		assert.Error(t, err) // Should be an error, e.g., mongo.ErrNoDocuments
	})
}
