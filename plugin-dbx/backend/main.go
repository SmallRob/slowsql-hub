package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"
)

const pluginID = "com.smallrob.slowsql-viewer"
const pluginVersion = "1.3.6"

// hubConfig 指向常驻 slowsql-hub 服务。sidecar 与 hub 同机或同网，可直连；
// DBX 工作台沙箱无网络访问，所有读取都经本 backend 代理。
type hubConfig struct {
	Host  string
	Port  int
	Token string
}

func (c hubConfig) base() string {
	host := c.Host
	if host == "" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("http://%s:%d", host, c.Port)
}

type plugin struct {
	mu          sync.Mutex
	connections map[string]hubConfig
	client      *http.Client
	defaultCfg  hubConfig
}

func envDefault() hubConfig {
	port, _ := strconv.Atoi(strings.TrimSpace(os.Getenv("SLOWSQL_HUB_PORT")))
	if port <= 0 {
		port = 8080
	}
	return hubConfig{
		Host:  strings.TrimSpace(os.Getenv("SLOWSQL_HUB_HOST")),
		Port:  port,
		Token: strings.TrimSpace(os.Getenv("SLOWSQL_HUB_TOKEN")),
	}
}

func main() {
	instance := &plugin{
		connections: map[string]hubConfig{},
		// 主动巡检（test/probe）需要建立数据库连接并执行 DMV/performance_schema 查询，
		// 比普通查询慢，放宽到 60s。
		client:      &http.Client{Timeout: 60 * time.Second},
		defaultCfg:  envDefault(),
	}
	metadata := dbxpluginsdk.Metadata{
		ID:           pluginID,
		Version:      pluginVersion,
		Capabilities: []string{"connections"},
	}
	server := dbxpluginsdk.NewServer(metadata, instance)
	if err := server.Serve(); err != nil {
		log.Fatalf("slowsql-viewer: %v", err)
	}
}

// Handle 是 stdio-jsonl 插件的唯一入口。
func (p *plugin) Handle(
	_ dbxpluginsdk.RequestContext,
	method string,
	params json.RawMessage,
	_ *dbxpluginsdk.Emitter,
) (any, *dbxpluginsdk.PluginError) {
	values := map[string]any{}
	if len(params) > 0 && string(params) != "null" {
		if err := json.Unmarshal(params, &values); err != nil {
			return nil, dbxpluginsdk.NewError(-32602, "Invalid request parameters")
		}
	}

	switch method {
	case "connection/test", "connection/connect":
		cfg, err := p.configFrom(values)
		if err != nil {
			return nil, err
		}
		status, proxyErr := p.probe(cfg)
		if proxyErr != nil {
			return nil, proxyErr
		}
		if method == "connection/connect" {
			if id := connectionID(values); id != "" {
				p.mu.Lock()
				p.connections[id] = cfg
				p.mu.Unlock()
			}
			status["connectionId"] = connectionID(values)
		}
		return status, nil
	case "connection/disconnect":
		if id := connectionID(values); id != "" {
			p.mu.Lock()
			delete(p.connections, id)
			p.mu.Unlock()
		}
		return map[string]any{"ok": true}, nil
	case "slowsql/status":
		cfg, err := p.configFor(values)
		if err != nil {
			return nil, err
		}
		status, proxyErr := p.probe(cfg)
		if proxyErr != nil {
			return nil, proxyErr
		}
		status["endpoint"] = cfg.base()
		return status, nil
	case "slowsql/stats", "slowsql/queries", "slowsql/top", "slowsql/dimensions", "slowsql/query":
		return p.proxy(values, hubAPIPath(method), false)
	case "slowsql/pool":
		return p.proxy(values, "/api/pool", false)
	case "slowsql/datasources":
		return p.proxy(values, "/api/datasources", false)
	case "slowsql/datasource/save", "slowsql/datasource/delete",
		"slowsql/datasource/test", "slowsql/datasource/probe", "slowsql/datasource/toggle":
		return p.proxy(values, datasourceAPIPath(method), true)
	case "slowsql/ingest":
		return p.proxy(values, "/api/ingest", true)
	case "slowsql/purge":
		return p.proxy(values, "/api/purge", true)
	default:
		return nil, dbxpluginsdk.MethodNotFound(method)
	}
}

// datasourceAPIPath 把数据源管理方法映射到 hub REST 端点（统一 POST + action，
// 避免 sidecar 额外实现 PUT/DELETE 透传）。
func datasourceAPIPath(method string) string {
	switch method {
	case "slowsql/datasource/save":
		return "/api/datasources/save"
	case "slowsql/datasource/delete":
		return "/api/datasources/delete"
	case "slowsql/datasource/test":
		return "/api/datasources/test"
	case "slowsql/datasource/probe":
		return "/api/datasources/probe"
	case "slowsql/datasource/toggle":
		return "/api/datasources/toggle"
	default:
		return ""
	}
}

// hubAPIPath 把插件方法映射到 hub 的 REST 端点。
func hubAPIPath(method string) string {
	switch method {
	case "slowsql/stats":
		return "/api/stats"
	case "slowsql/queries":
		return "/api/queries"
	case "slowsql/top":
		return "/api/top"
	case "slowsql/dimensions":
		return "/api/dimensions"
	case "slowsql/query":
		return "/api/query"
	default:
		return ""
	}
}

// configFor 优先用工作台 connectionId 对应的连接配置，否则用环境变量默认值。
// 这样即使没有在 DBX 里建连接，直接打开 workbench 也能读到本机 hub 数据。
func (p *plugin) configFor(values map[string]any) (hubConfig, *dbxpluginsdk.PluginError) {
	if id := connectionID(values); id != "" {
		p.mu.Lock()
		cfg, ok := p.connections[id]
		p.mu.Unlock()
		if ok {
			return cfg, nil
		}
		// 连接未在内存中（sidecar 重启/多标签）：从连接配置字段即时解析。
		if parsed, err := p.configFrom(values); err == nil {
			return parsed, nil
		}
	}
	return p.defaultCfg, nil
}

func (p *plugin) configFrom(values map[string]any) (hubConfig, *dbxpluginsdk.PluginError) {
	connection, _ := values["connection"].(map[string]any)
	external, _ := connection["external_config"].(map[string]any)
	if external == nil {
		external, _ = values["external_config"].(map[string]any)
	}
	pick := func(key string) any {
		if external != nil {
			if v, ok := external[key]; ok && v != nil && v != "" {
				return v
			}
		}
		if connection != nil {
			if v, ok := connection[key]; ok && v != nil && v != "" {
				return v
			}
		}
		return values[key]
	}
	cfg := p.defaultCfg
	if host := strings.TrimSpace(stringOr(pick("hub_host"))); host != "" {
		cfg.Host = host
	}
	if port := intValue(pick("hub_port"), 0); port > 0 && port <= 65535 {
		cfg.Port = port
	}
	if token := strings.TrimSpace(stringOr(pick("ingest_token"))); token != "" {
		cfg.Token = token
	}
	return cfg, nil
}

func (p *plugin) probe(cfg hubConfig) (map[string]any, *dbxpluginsdk.PluginError) {
	req, err := http.NewRequest(http.MethodGet, cfg.base()+"/health", nil)
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, "bad hub endpoint: "+err.Error())
	}
	p.authorize(req, cfg)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, fmt.Sprintf("无法连接 slowsql-hub %s：%v（确认常驻服务在运行）", cfg.base(), err))
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, dbxpluginsdk.NewError(-32000, fmt.Sprintf("hub /health 返回 %d: %s", resp.StatusCode, string(body)))
	}
	return map[string]any{
		"success":  true,
		"message":  fmt.Sprintf("Connected to slowsql-hub at %s", cfg.base()),
		"endpoint": cfg.base(),
		"health":   json.RawMessage(body),
	}, nil
}

func (p *plugin) authorize(req *http.Request, cfg hubConfig) {
	if cfg.Token == "" {
		return
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	req.Header.Set("X-OTLP-Token", cfg.Token)
}

// proxy 把 UI 参数转成 hub 查询串并原样返回 hub 的 JSON，避免双端 schema 漂移。
func (p *plugin) proxy(values map[string]any, path string, post bool) (any, *dbxpluginsdk.PluginError) {
	cfg, cfgErr := p.configFor(values)
	if cfgErr != nil {
		return nil, cfgErr
	}
	query := url.Values{}
	for key, value := range values {
		switch key {
		case "connectionId", "connection", "external_config", "id", "body":
			continue
		}
		text := flatString(value)
		if text != "" {
			query.Set(key, text)
		}
	}
	endpoint := cfg.base() + path
	// /api/query/<id> 是路径参数，不是查询参数。
	if path == "/api/query" {
		if id := flatString(values["id"]); id != "" {
			endpoint += "/" + url.PathEscape(id)
		} else {
			return nil, dbxpluginsdk.NewError(-32602, "id is required")
		}
	}
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	var req *http.Request
	var err error
	if post {
		// ingest/purge 调用方把真实载荷放在 body 字段；其余参数只用于路由。
		payload := any(values)
		if inner, ok := values["body"]; ok {
			payload = inner
		}
		body, _ := json.Marshal(payload)
		req, err = http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
		}
	} else {
		req, err = http.NewRequest(http.MethodGet, endpoint, nil)
	}
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, "bad request: "+err.Error())
	}
	p.authorize(req, cfg)
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, fmt.Sprintf("请求 hub 失败：%v", err))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, "read hub response failed: "+err.Error())
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, dbxpluginsdk.NewError(-32000, fmt.Sprintf("hub 返回 %d: %s", resp.StatusCode, string(body)))
	}
	// json.RawMessage 由 SDK 原样嵌入响应，保留 hub 的数据结构。
	return json.RawMessage(body), nil
}

func connectionID(values map[string]any) string {
	if connection, ok := values["connection"].(map[string]any); ok {
		if id, _ := connection["id"].(string); id != "" {
			return id
		}
	}
	if id, _ := values["connectionId"].(string); id != "" {
		return id
	}
	return ""
}

func flatString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	case bool:
		return strconv.FormatBool(typed)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	case json.Number:
		return typed.String()
	case []any:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			if s := flatString(item); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(typed)
	}
}

func stringOr(value any) string {
	if s, ok := value.(string); ok {
		return s
	}
	if value == nil {
		return ""
	}
	return fmt.Sprint(value)
}

func intValue(value any, fallback int) int {
	switch typed := value.(type) {
	case float64:
		return int(typed)
	case int:
		return typed
	case int64:
		return int(typed)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(typed)); err == nil {
			return n
		}
	}
	return fallback
}
