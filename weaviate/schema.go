// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"context"
	"net/http"
	"net/url"
)

// Class is a collection's schema.
type Class struct {
	Class       string     `json:"class"`
	Description string     `json:"description,omitempty"`
	Properties  []Property `json:"properties,omitempty"`
	// Vectorizer is the module that makes vectors, or none to bring your
	// own.
	Vectorizer string `json:"vectorizer,omitempty"`
	// VectorIndexType is hnsw, flat or dynamic.
	VectorIndexType string `json:"vectorIndexType,omitempty"`
	// VectorIndexConfig is the index's settings, such as distance (cosine,
	// dot, l2-squared, hamming, manhattan) and efConstruction.
	VectorIndexConfig map[string]any `json:"vectorIndexConfig,omitempty"`
	// VectorConfig are named vectors, each with its own vectorizer and
	// index.
	VectorConfig map[string]VectorConfig `json:"vectorConfig,omitempty"`
	// ModuleConfig configures modules for the class.
	ModuleConfig map[string]any `json:"moduleConfig,omitempty"`
	// MultiTenancyConfig, InvertedIndexConfig, ReplicationConfig and
	// ShardingConfig pass through as Weaviate has them.
	MultiTenancyConfig  *MultiTenancyConfig `json:"multiTenancyConfig,omitempty"`
	InvertedIndexConfig map[string]any      `json:"invertedIndexConfig,omitempty"`
	ReplicationConfig   map[string]any      `json:"replicationConfig,omitempty"`
	ShardingConfig      map[string]any      `json:"shardingConfig,omitempty"`
}

// VectorConfig is a named vector's settings.
type VectorConfig struct {
	// Vectorizer is {"none": {}} to bring your own, or a module and its
	// settings.
	Vectorizer        map[string]any `json:"vectorizer"`
	VectorIndexType   string         `json:"vectorIndexType,omitempty"`
	VectorIndexConfig map[string]any `json:"vectorIndexConfig,omitempty"`
}

// MultiTenancyConfig turns on tenants for a class.
type MultiTenancyConfig struct {
	Enabled              bool `json:"enabled"`
	AutoTenantCreation   bool `json:"autoTenantCreation,omitempty"`
	AutoTenantActivation bool `json:"autoTenantActivation,omitempty"`
}

// Property is a class's property.
type Property struct {
	Name string `json:"name"`
	// DataType is the type, such as text, text[], int, number, boolean,
	// date, uuid, geoCoordinates, blob or object, or a class to reference.
	DataType    []string `json:"dataType"`
	Description string   `json:"description,omitempty"`
	// Tokenization is how text is split for keyword search: word,
	// lowercase, whitespace, field and others.
	Tokenization      string `json:"tokenization,omitempty"`
	IndexFilterable   *bool  `json:"indexFilterable,omitempty"`
	IndexSearchable   *bool  `json:"indexSearchable,omitempty"`
	IndexRangeFilters *bool  `json:"indexRangeFilters,omitempty"`
	// NestedProperties are an object's properties.
	NestedProperties []Property     `json:"nestedProperties,omitempty"`
	ModuleConfig     map[string]any `json:"moduleConfig,omitempty"`
}

// CreateClass creates a class.
func (c *Client) CreateClass(ctx context.Context, class Class) error {
	if err := name("class", class.Class); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v1/schema", nil, class, nil)
}

// Class returns a class's schema.
func (c *Client) Class(ctx context.Context, class string) (*Class, error) {
	if err := name("class", class); err != nil {
		return nil, err
	}
	out := &Class{}
	if err := c.do(ctx, http.MethodGet, "/v1/schema/"+class, nil, nil, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Classes returns every class's schema.
func (c *Client) Classes(ctx context.Context) ([]Class, error) {
	var out struct {
		Classes []Class `json:"classes"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/schema", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Classes, nil
}

// ClassExists reports whether a class exists.
func (c *Client) ClassExists(ctx context.Context, class string) (bool, error) {
	_, err := c.Class(ctx, class)
	if IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// DeleteClass deletes a class and its objects.
func (c *Client) DeleteClass(ctx context.Context, class string) error {
	if err := name("class", class); err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, "/v1/schema/"+class, nil, nil, nil)
}

// AddProperty adds a property to a class.
func (c *Client) AddProperty(ctx context.Context, class string, p Property) error {
	if err := name("class", class); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v1/schema/"+class+"/properties", nil, p, nil)
}

// Tenant is a tenant of a class with multi-tenancy, and its activity
// status: ACTIVE, INACTIVE or OFFLOADED.
type Tenant struct {
	Name           string `json:"name"`
	ActivityStatus string `json:"activityStatus,omitempty"`
}

// AddTenants adds tenants to a class.
func (c *Client) AddTenants(ctx context.Context, class string, tenants ...Tenant) error {
	if err := name("class", class); err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v1/schema/"+class+"/tenants", nil, tenants, nil)
}

// Tenants lists a class's tenants.
func (c *Client) Tenants(ctx context.Context, class string) ([]Tenant, error) {
	if err := name("class", class); err != nil {
		return nil, err
	}
	var out []Tenant
	err := c.do(ctx, http.MethodGet, "/v1/schema/"+class+"/tenants", nil, nil, &out)
	return out, err
}

// DeleteTenants deletes tenants and their objects.
func (c *Client) DeleteTenants(ctx context.Context, class string, tenants ...string) error {
	if err := name("class", class); err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, "/v1/schema/"+class+"/tenants", nil, tenants, nil)
}

func tenantQuery(tenant string) url.Values {
	if tenant == "" {
		return nil
	}
	return url.Values{"tenant": {tenant}}
}
