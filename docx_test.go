package docx

import (
	"context"
	"flag"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/bson"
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

func TestCRUD(t *testing.T) {
	err := flag.Set("docx.mongo.uri", "mongodb://127.0.0.1:27017/test_db")
	if err != nil {
		t.Fatalf("failed to set mongo uri flag: %v", err)
	}
	if err := Connect(); err != nil {
		t.Fatalf("Failed to connect to mongodb: %v", err)
	}

	ctx := context.Background()
	var createdData *TestData

	t.Run("Create", func(t *testing.T) {
		data := TestData{
			Name: "test-user",
			Age:  18,
		}
		inserted, err := Insert(&data).Do(ctx)
		assert.NoError(t, err)
		assert.NotNil(t, inserted)
		assert.NotEmpty(t, inserted.Id)
		assert.Equal(t, "test-user", inserted.Name)
		createdData = inserted
	})

	if createdData == nil {
		t.Fatal("Create step failed, cannot proceed with other tests")
	}

	t.Run("Read", func(t *testing.T) {
		var found TestData
		err := GetInto(&found).ById(createdData.Id).Do(ctx)
		assert.NoError(t, err)
		assert.Equal(t, createdData.Id, found.Id)
		assert.Equal(t, "test-user", found.Name)
		assert.Equal(t, 18, found.Age)
	})

	t.Run("Update", func(t *testing.T) {
		updateData := *createdData
		updateData.Age = 25
		err := Update(&updateData).Filter(bson.M{"_id": createdData.Id}).Do(ctx)
		assert.NoError(t, err)

		var updated TestData
		err = GetInto(&updated).ById(createdData.Id).Do(ctx)
		assert.NoError(t, err)
		assert.Equal(t, 25, updated.Age)
	})

	t.Run("Delete", func(t *testing.T) {
		filter := &TestData{}
		filter.Id = createdData.Id
		err := DeleteWhere(filter).Do(ctx)
		assert.NoError(t, err)

		var deleted TestData
		err = GetInto(&deleted).ById(createdData.Id).Do(ctx)
		assert.Error(t, err) // Should be an error, e.g., mongo.ErrNoDocuments
	})
}
