// Package contracts embeds Blinkut OpenAPI and AsyncAPI contract specifications.
package contracts

import _ "embed"

// OpenAPIV1 contains the embedded OpenAPI 3.1 REST specification.
//
//go:embed openapi/blinkut-v1.yaml
var OpenAPIV1 []byte

// AsyncAPIV1 contains the embedded AsyncAPI 3.0 event backbone specification.
//
//go:embed events/asyncapi.yaml
var AsyncAPIV1 []byte
