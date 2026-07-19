package main

// ToolRequest represents a message sent from Control Plane to Worker
type ToolRequest struct {
	AgentID    string                 `json:"agent_id"`
	RunID      string                 `json:"run_id"`
	ToolName   string                 `json:"tool_name"`
	ToolCallID string                 `json:"tool_call_id"`
	Arguments  map[string]interface{} `json:"arguments"`
}

// ToolResponse represents a message sent from Worker to Control Plane
type ToolResponse struct {
	AgentID    string `json:"agent_id"`
	RunID      string `json:"run_id"`
	ToolName   string `json:"tool_name"`
	ToolCallID string `json:"tool_call_id"`
	Result     string `json:"result"`
	Status     string `json:"status"`
}

// RunAgentRequest is the payload for the HTTP API to start an agent
type RunAgentRequest struct {
	AgentID string `json:"agent_id"`
	Prompt  string `json:"prompt"`
}