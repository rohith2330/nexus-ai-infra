package main

import (
	"log"
	"sync"

	"github.com/sashabaranov/go-openai"
)

// ToolRegistry is a thread-safe store for dynamically registered tools
type ToolRegistry struct {
	sync.RWMutex
	tools []openai.Tool
}

// SetTools updates the registry with new tools from the SDK
func (tr *ToolRegistry) SetTools(tools []openai.Tool) {
	tr.Lock()
	defer tr.Unlock()
	tr.tools = tools
	log.Printf("️ [Registry] Updated with %d tools.", len(tools))
}

// GetTools safely retrieves the current list of tools
func (tr *ToolRegistry) GetTools() []openai.Tool {
	tr.RLock()
	defer tr.RUnlock()
	return tr.tools
}

// GlobalRegistry is the singleton instance used across the app
var GlobalRegistry = &ToolRegistry{}