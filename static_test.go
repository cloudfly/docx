package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var expectedContent []byte

func init() {
	var err error
	expectedContent, err = os.ReadFile(filepath.Join("static", "index.html"))
	if err != nil {
		panic(err)
	}
}

func TestStaticHandler(t *testing.T) {
	// 验证 StaticHandler 是否已正确初始化
	t.Run("Initialization", func(t *testing.T) {
		assert.NotNil(t, StaticHandler, "StaticHandler should be initialized")
	})

	// 测试对根目录的请求（会导致重定向到带斜杠的路径）
	t.Run("ServeRootRedirect", func(t *testing.T) {
		code, header, body := doRequest("GET", "/", nil)
		assert.Equal(t, 200, code)
		assert.Contains(t, header.Get("Content-Type"), "text/html")
		assert.Equal(t, string(expectedContent), body, "Served content should match file content")
	})

	// 测试对 index.html 的请求
	t.Run("ServeIndexHTML", func(t *testing.T) {
		code, header, _ := doRequest("GET", "/style.css", nil)
		assert.Equal(t, 200, code)
		assert.Contains(t, header.Get("Content-Type"), "text/css")
		//	assert.Equal(t, string(expectedContent), body, "Served content should match file content")
	})

	// 测试不存在的文件
	t.Run("NotFound", func(t *testing.T) {
		code, _, _ := doRequest(http.MethodGet, "/nonexist.html", nil)
		assert.Equal(t, http.StatusNotFound, code)
	})
}

func TestStaticHandlerWithStripPrefix(t *testing.T) {
	// 测试与 http.StripPrefix 结合使用的情况
	// 这模拟了 main.go 中的用法: mux.Handle("/admin", http.StripPrefix("/admin/", StaticHandler))

	t.Run("StripPrefixSimulation", func(t *testing.T) {
		// 创建一个处理器，模拟 StripPrefix 的效果
		handler := http.StripPrefix("/admin", StaticHandler)
		code, _, body := doRequestWithHandler(handler, http.MethodGet, "/admin/index.html", nil)
		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, string(expectedContent), body, "Served content should match file content after prefix stripping")
	})
}

func TestStaticHandlerIntegration(t *testing.T) {
	// 完整集成测试，模拟 main.go 中的路由设置
	t.Run("FullRouteIntegration", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.Handle("/admin/", http.StripPrefix("/admin/", StaticHandler))

		server := httptest.NewServer(mux)
		defer server.Close()

		// 测试访问 admin 下的静态文件
		resp, err := http.Get(server.URL + "/admin/index.html")
		require.NoError(t, err)
		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		// 读取原始文件内容进行比较
		expectedContent, err := os.ReadFile(filepath.Join("static", "index.html"))
		require.NoError(t, err)

		assert.Equal(t, string(expectedContent), string(body), "Response body should match file content")
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})
}

func TestStaticHandlerSecurity(t *testing.T) {
	// 测试安全相关功能，如路径遍历防护
	t.Run("PathTraversalProtection", func(t *testing.T) {
		// 尝试路径遍历攻击
		req := httptest.NewRequest("GET", "/../../../etc/passwd", nil)
		recorder := httptest.NewRecorder()

		StaticHandler.ServeHTTP(recorder, req)

		// 应该返回 404，而不是泄露系统文件
		assert.Equal(t, http.StatusNotFound, recorder.Code)
	})

	t.Run("EncodedPathTraversalProtection", func(t *testing.T) {
		// 尝试编码后的路径遍历攻击
		req := httptest.NewRequest("GET", "/..%2F..%2F..%2Fetc%2Fpasswd", nil)
		recorder := httptest.NewRecorder()

		StaticHandler.ServeHTTP(recorder, req)

		// 应该返回 404
		assert.Equal(t, http.StatusNotFound, recorder.Code)
	})
}

func doRequest(method string, path string, body io.Reader) (int, http.Header, string) {
	return doRequestWithHandler(StaticHandler, method, path, body)
}

func doRequestWithHandler(handler http.Handler, method string, path string, body io.Reader) (int, http.Header, string) {
	recorder := httptest.NewRecorder()
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(method, path, body)
		handler.ServeHTTP(recorder, req)
		if recorder.Code == http.StatusMovedPermanently {
			location := recorder.Header().Get("Location")
			path = location
		} else {
			break
		}
	}
	return recorder.Code, recorder.Header(), recorder.Body.String()
}
