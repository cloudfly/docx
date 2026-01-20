package docx

import (
	"context"
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type TestData struct {
	Base `bson:",inline"`
	Name string `bson:"name"`
	Age  int    `bson:"age"`
}

func (td *TestData) GetBase() *Base {
	return &td.Base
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
	flag.Set("docx.mongo.uri", "mongodb://127.0.0.1:27017/docx_test")

	err := Connect()
	require.NoError(t, err)

	ctx := context.Background()
	var createdData *TestData

	t.Run("Create", func(t *testing.T) {
		data := TestData{
			Base: Base{},
			Name: "test-user",
			Age:  18,
		}
		inserted, err := Insert(ctx, &data)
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
		err := Get(ctx, &found, ById(*createdData.Id))
		assert.NoError(t, err)
		assert.Equal(t, createdData.Id, found.Id)
		assert.Equal(t, "test-user", found.Name)
		assert.Equal(t, 18, found.Age)
		version = *found.Version
	})

	t.Run("Update", func(t *testing.T) {
		updateData := &TestData{
			Age: 25,
		}
		err := Update(ctx, updateData, ById(*createdData.Id))
		assert.NoError(t, err)

		var updated TestData
		err = Get(ctx, &updated, ById(*createdData.Id))
		assert.NoError(t, err)
		assert.Equal(t, 25, updated.Age)
		assert.Equal(t, version+1, *updated.Version)
	})

	t.Run("Delete", func(t *testing.T) {
		filter := TestDataFilter{}
		filter.Id = createdData.Id
		err := DeleteWhere(ctx, &filter)
		assert.NoError(t, err)

		var deleted TestData
		err = Get(ctx, &deleted, ById(*createdData.Id))
		assert.Error(t, err) // Should be an error, e.g., mongo.ErrNoDocuments
	})
}
