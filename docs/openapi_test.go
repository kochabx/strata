package docs

import (
	"encoding/json/v2"
	"testing"
)

func TestOpenAPIJSONIsValid(t *testing.T) {

	var document struct {
		OpenAPI           string                    `json:"openapi"`
		JSONSchemaDialect string                    `json:"jsonSchemaDialect"`
		Paths             map[string]map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(OpenAPIJSON, &document); err != nil {
		t.Fatal(err)
	}
	if document.OpenAPI != "3.1.0" {
		t.Fatalf("OpenAPI version = %q, want 3.1.0", document.OpenAPI)
	}
	if document.JSONSchemaDialect == "" {
		t.Fatal("OpenAPI 3.1 document must declare its JSON Schema dialect")
	}
	for path, method := range map[string]string{
		"/v1/files": "get", "/v1/files/search": "post", "/v1/files/aggregate": "post", "/v1/files/read": "get", "/v1/nodes": "get", "/v1/status": "get",
	} {
		if methods := document.Paths[path]; len(methods) != 1 || methods[method] == nil {
			t.Errorf("%s: expected only %s", path, method)
		}
	}
	for _, removed := range []string{"/v1/archives", "/v1/archive-jobs/{id}"} {
		if _, ok := document.Paths[removed]; ok {
			t.Errorf("removed path %s still documented", removed)
		}
	}
}
