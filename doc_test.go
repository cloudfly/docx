package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// User 结构体用于生成多样化的测试数据
type User struct {
	Name      string   `json:"name"`
	Email     string   `json:"email"`
	Phone     string   `json:"phone"`
	AvatarURL string   `json:"avatar_url"`
	Age       int      `json:"age"`
	IsActive  bool     `json:"is_active"`
	Roles     []string `json:"roles"`
	Address   struct {
		Street string `json:"street"`
		City   string `json:"city"`
	} `json:"address"`
	CreatedAt time.Time `json:"created_at"`
	Height    float64   `json:"height"`
}

func TestActionHandler(t *testing.T) {
	*mongoUrl = "mongodb://localhost:27017/docx_test"
	require.NoError(t, connect(context.Background()))
	handler := http.HandlerFunc(DocHandler)

	// 模拟用户数据
	user := User{
		Name:      "John Doe",
		Email:     "john.doe@example.com",
		Phone:     "123-456-7890",
		AvatarURL: "http://example.com/avatar.png",
		Age:       30,
		IsActive:  true,
		Roles:     []string{"admin", "user"},
		CreatedAt: time.Now(),
		Height:    180.5,
	}
	user.Address.Street = "123 Main St"
	user.Address.City = "Anytown"

	t.Run("WrongMethod - 错误的 HTTP 方法", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusMethodNotAllowed, rr.Code)
	})

	t.Run("InvalidURLFormat - 无效的 URL 格式", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/invalid-url", bytes.NewBuffer([]byte("{}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("UnknownAction - 未知的操作", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/unknownAction", bytes.NewBuffer([]byte("{}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("insertOne - 成功插入单个文档", func(t *testing.T) {
		content, err := json.Marshal(user)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, "/users/insertOne", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err = json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "insertedId")
	})

	t.Run("insertOne - 无效的 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/insertOne", bytes.NewBuffer([]byte("{invalid json}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("insertMany - 成功插入多个文档", func(t *testing.T) {
		users := []map[string]interface{}{
			{"name": "Alice", "email": "alice@example.com", "age": 25},
			{"name": "Bob", "email": "bob@example.com", "age": 30},
		}

		var buf bytes.Buffer
		encoder := json.NewEncoder(&buf)
		for _, user := range users {
			err := encoder.Encode(user)
			require.NoError(t, err)
		}

		req := httptest.NewRequest(http.MethodPost, "/users/insertMany", &buf)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "insertedIds")
		insertedIds := response["insertedIds"].([]interface{})
		assert.Len(t, insertedIds, 2)
	})

	t.Run("insertMany - 空数组", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/insertMany", bytes.NewBuffer([]byte("")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "insertedIds")
		insertedIds := response["insertedIds"].([]interface{})
		assert.Len(t, insertedIds, 0)
	})

	t.Run("find - 查找所有文档", func(t *testing.T) {
		// 先插入一些测试数据
		testUser := map[string]interface{}{
			"name": "Test User",
			"age":  25,
		}
		content, _ := json.Marshal(testUser)
		insertReq := httptest.NewRequest(http.MethodPost, "/users/insertOne", bytes.NewBuffer(content))
		insertRR := httptest.NewRecorder()
		handler.ServeHTTP(insertRR, insertReq)

		// 测试查找
		findReq := httptest.NewRequest(http.MethodPost, "/users/find", bytes.NewBuffer([]byte("{}")))
		findRR := httptest.NewRecorder()
		handler.ServeHTTP(findRR, findReq)

		assert.Equal(t, http.StatusOK, findRR.Code, findRR.Body.String())

		var response map[string]interface{}
		err := json.Unmarshal(findRR.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "documents")
	})

	t.Run("find - 带过滤条件的查找", func(t *testing.T) {
		filter := map[string]interface{}{
			"filter": map[string]interface{}{
				"age": map[string]interface{}{"$gt": 20},
			},
		}
		content, _ := json.Marshal(filter)
		req := httptest.NewRequest(http.MethodPost, "/users/find", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("find - 无效的 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/find", bytes.NewBuffer([]byte("{invalid json}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("findOne - 查找单个文档", func(t *testing.T) {
		filter := map[string]interface{}{
			"filter": map[string]interface{}{
				"name": "John Doe",
			},
		}
		content, _ := json.Marshal(filter)
		req := httptest.NewRequest(http.MethodPost, "/users/findOne", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("findOne - 未找到文档", func(t *testing.T) {
		filter := map[string]interface{}{
			"filter": map[string]interface{}{
				"name": "NonExistentUser",
			},
		}
		content, _ := json.Marshal(filter)
		req := httptest.NewRequest(http.MethodPost, "/users/findOne", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)
		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		document := response["document"]
		assert.Nil(t, document)
	})

	t.Run("updateOne - 更新单个文档", func(t *testing.T) {
		updateReq := map[string]interface{}{
			"filter": map[string]interface{}{
				"name": "John Doe",
			},
			"patch": map[string]interface{}{
				"age": 31,
			},
			"upsert": false,
		}
		content, _ := json.Marshal(updateReq)
		req := httptest.NewRequest(http.MethodPost, "/users/updateOne", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "matchedCount")
		assert.Contains(t, response, "modifiedCount")
	})

	t.Run("updateOne - 无效的 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/updateOne", bytes.NewBuffer([]byte("{invalid json}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("updateMany - 批量更新文档", func(t *testing.T) {
		updateReq := map[string]interface{}{
			"filter": map[string]interface{}{
				"age": map[string]interface{}{"$lt": 40},
			},
			"patch": map[string]interface{}{
				"category": "young",
			},
		}
		content, _ := json.Marshal(updateReq)
		req := httptest.NewRequest(http.MethodPost, "/users/updateMany", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("deleteOne - 删除单个文档", func(t *testing.T) {
		deleteReq := map[string]interface{}{
			"filter": map[string]interface{}{
				"name": "Test User",
			},
		}
		content, _ := json.Marshal(deleteReq)
		req := httptest.NewRequest(http.MethodPost, "/users/deleteOne", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "deletedCount")
	})

	t.Run("deleteOne - 无效的 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/deleteOne", bytes.NewBuffer([]byte("{invalid json}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("aggregate - 聚合查询", func(t *testing.T) {
		pipeline := []map[string]interface{}{
			{
				"$group": map[string]interface{}{
					"_id":   "$age",
					"count": map[string]interface{}{"$sum": 1},
				},
			},
			{
				"$sort": map[string]interface{}{
					"_id": 1,
				},
			},
		}
		content, _ := json.Marshal(pipeline)
		req := httptest.NewRequest(http.MethodPost, "/users/aggregate", bytes.NewBuffer(content))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)

		assert.Equal(t, http.StatusOK, rr.Code)

		var response map[string]interface{}
		err := json.Unmarshal(rr.Body.Bytes(), &response)
		require.NoError(t, err)
		assert.Contains(t, response, "documents")
	})

	t.Run("aggregate - 无效的 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/aggregate", bytes.NewBuffer([]byte("{invalid json}")))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusBadRequest, rr.Code)
	})

	t.Run("find - 空请求体", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/find", nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("findOne - 空请求体", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/findOne", nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusOK, rr.Code)
	})

	t.Run("deleteMany - 清空所有测试数据", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/users/deleteMany", bytes.NewBuffer([]byte(`{"filter": {"name": {"$ne": "NonExistentUser"}}}`)))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		assert.Equal(t, http.StatusOK, rr.Code)
	})
}
