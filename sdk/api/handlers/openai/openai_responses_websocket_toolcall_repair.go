package openai

import (
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/MoeForge/moego/ojson"
)

const websocketToolCacheMaxPerSession = 256

// Only overlapping connections for the same caller and thread share tool items.
type websocketToolSessionKey struct {
	callerScope string
	threadID    string
}

var websocketToolSessions = make(map[websocketToolSessionKey]*responsesWebsocketToolCache)
var websocketToolSessionsMu sync.Mutex

type responsesWebsocketToolCache struct {
	key  websocketToolSessionKey
	refs int // guarded by websocketToolSessionsMu

	mu      sync.RWMutex
	calls   websocketToolItems
	outputs websocketToolItems
}

type responsesWebsocketToolCacheTurn struct {
	cache   *responsesWebsocketToolCache
	reset   bool
	calls   websocketToolItems
	outputs websocketToolItems
}

// Codex scopes call IDs to the output kind. Local shell calls return function outputs.
type websocketToolKey struct {
	outputType string
	callID     string
}

type websocketToolItems struct {
	byID  map[websocketToolKey]string
	order []websocketToolKey
}

func (items *websocketToolItems) put(key websocketToolKey, raw string) {
	if items.byID == nil {
		items.byID = make(map[websocketToolKey]string)
	}
	if _, exists := items.byID[key]; !exists {
		items.order = append(items.order, key)
	}
	items.byID[key] = raw
}

func (items *websocketToolItems) merge(turn websocketToolItems) {
	for _, id := range turn.order {
		items.put(id, turn.byID[id])
		if len(items.order) > websocketToolCacheMaxPerSession {
			delete(items.byID, items.order[0])
			items.order[0] = websocketToolKey{}
			items.order = items.order[1:]
		}
	}
}

func responsesWebsocketToolThreadID(headers http.Header) string {
	// Codex can share a routing session across distinct threads.
	for _, key := range []string{"Thread-Id", "Thread_id", "X-Client-Request-Id"} {
		if id := strings.TrimSpace(headers.Get(key)); id != "" {
			return id
		}
	}
	if raw := headers.Get("X-Codex-Turn-Metadata"); raw != "" {
		for _, key := range []string{"thread_id", "session_id"} {
			if id := strings.TrimSpace(ojson.Get(raw, key).String()); id != "" {
				return id
			}
		}
	}
	if id := strings.TrimSpace(headers.Get("Session-Id")); id != "" {
		return id
	}
	return strings.TrimSpace(headers.Get("Session_id"))
}

func retainResponsesWebsocketToolCache(callerScope, threadID string) *responsesWebsocketToolCache {
	if threadID == "" {
		return nil
	}
	key := websocketToolSessionKey{callerScope: callerScope, threadID: threadID}
	websocketToolSessionsMu.Lock()
	defer websocketToolSessionsMu.Unlock()
	cache := websocketToolSessions[key]
	if cache == nil {
		cache = &responsesWebsocketToolCache{key: key}
		websocketToolSessions[key] = cache
	}
	cache.refs++
	return cache
}

func (c *responsesWebsocketToolCache) release() {
	if c == nil {
		return
	}
	websocketToolSessionsMu.Lock()
	defer websocketToolSessionsMu.Unlock()
	c.refs--
	if c.refs == 0 {
		delete(websocketToolSessions, c.key)
	}
}

func (c *responsesWebsocketToolCache) beginTurn(reset bool) *responsesWebsocketToolCacheTurn {
	if c == nil {
		return nil
	}
	return &responsesWebsocketToolCacheTurn{cache: c, reset: reset}
}

func (t *responsesWebsocketToolCacheTurn) recordSnapshot(output ojson.Result) {
	if t == nil {
		return
	}
	output.ForEach(func(_, item ojson.Result) bool {
		call := responsesWebsocketInputItemFromResult(item)
		if call.isCompleteToolCall() {
			t.recordCall(call)
		}
		return true
	})
}

func (t *responsesWebsocketToolCacheTurn) recordCall(call responsesWebsocketInputItem) {
	if t != nil {
		t.calls.record(call.tool, responsesWebsocketReplaySanitizedItem(call.raw))
	}
}

func (items *websocketToolItems) record(key websocketToolKey, raw string) {
	// Detach just the tool item and its key from the full request or response.
	key.callID = strings.Clone(key.callID)
	items.put(key, strings.Clone(raw))
}

func (t *responsesWebsocketToolCacheTurn) commit() {
	if t == nil {
		return
	}
	c := t.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.reset {
		c.calls = websocketToolItems{}
		c.outputs = websocketToolItems{}
	}
	c.calls.merge(t.calls)
	c.outputs.merge(t.outputs)
}

// Record client items before repair so a later turn can supply the missing half.
func (t *responsesWebsocketToolCacheTurn) recordInput(payload []byte) ([]ojson.Result, []responsesWebsocketInputItem) {
	input, errInput := responsesWebsocketRequestInput(payload)
	if errInput != nil {
		return nil, nil
	}
	rawItems := input.Array()
	items := make([]responsesWebsocketInputItem, 0, len(rawItems))
	for _, raw := range rawItems {
		item := responsesWebsocketInputItemFromResult(raw)
		items = append(items, item)
		if t != nil && item.tool.callID != "" {
			if item.itemType == item.tool.outputType {
				t.outputs.record(item.tool, item.raw)
			} else {
				t.calls.record(item.tool, item.raw)
			}
		}
	}
	return rawItems, items
}

func (c *responsesWebsocketToolCache) prepareFallbackTurn(payload []byte, reset bool) ([]byte, *responsesWebsocketToolCacheTurn) {
	turn := c.beginTurn(reset)
	rawItems, items := turn.recordInput(payload)
	if len(items) == 0 {
		return payload, turn
	}
	if c != nil && !reset {
		items = c.repairPairs(items)
	}
	items, errDedupe := dedupeResponsesWebsocketInputItems(items)
	if errDedupe != nil || slices.EqualFunc(items, rawItems, func(item responsesWebsocketInputItem, raw ojson.Result) bool {
		return item.raw == raw.Raw
	}) {
		return payload, turn
	}
	return replaceResponsesWebsocketInput(payload, items), turn
}

// All pairs in one transcript come from the same committed cache state.
func (c *responsesWebsocketToolCache) repairPairs(items []responsesWebsocketInputItem) []responsesWebsocketInputItem {
	callPresent, outputPresent := responsesWebsocketToolIDs(items)
	c.mu.RLock()
	defer c.mu.RUnlock()
	filtered := make([]responsesWebsocketInputItem, 0, len(items))
	for _, item := range items {
		if item.tool.outputType == "" {
			filtered = append(filtered, item)
			continue
		}
		if item.itemType == item.tool.outputType {
			if item.tool.callID == "" {
				// Codex sends standalone named results for heartbeat and delegation
				// input. These intentionally have no preceding call or call_id.
				name := ojson.Get(item.raw, "name")
				if item.itemType == "function_call_output" && name.Type == ojson.String && strings.TrimSpace(name.String()) != "" {
					filtered = append(filtered, item)
				}
				continue
			}

			if callPresent[item.tool] {
				filtered = append(filtered, item)
				continue
			}

			// Include a cached call once, before its first output.
			if cached, ok := c.calls.byID[item.tool]; ok {
				cachedItem := responsesWebsocketInputItemFromResult(ojson.Parse(cached))
				filtered = append(filtered, cachedItem, item)
				callPresent[item.tool] = true
			}
			continue
		}
		if outputPresent[item.tool] {
			filtered = append(filtered, item)
			continue
		}

		if cached, ok := c.outputs.byID[item.tool]; ok {
			cachedItem := responsesWebsocketInputItemFromResult(ojson.Parse(cached))
			filtered = append(filtered, item, cachedItem)
			outputPresent[item.tool] = true
		}
	}

	return filtered
}
