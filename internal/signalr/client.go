// Package signalr provides a SignalR client for connecting to SimpliDev MCP server
// in cloud agent pool mode.
package signalr

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/philippseith/signalr"
)

// TaskAssignment represents a task received from the coordinator
type TaskAssignment struct {
	TaskID   string `json:"taskId"`
	Prompt   string `json:"prompt"`
	IssueKey string `json:"issueKey,omitempty"`
	Workflow string `json:"workflow,omitempty"`
	Priority int    `json:"priority,omitempty"`
}

// StatusUpdate represents a status update to send to the coordinator
type StatusUpdate struct {
	AgentID  string `json:"agentId"`
	TaskID   string `json:"taskId"`
	Status   string `json:"status"` // idle, working, completed, error
	Message  string `json:"message,omitempty"`
	Progress int    `json:"progress,omitempty"` // 0-100
}

// TaskClaimRequest represents a request to claim a task
type TaskClaimRequest struct {
	TaskID  string `json:"taskId"`
	AgentID string `json:"agentId"`
}

// TaskClaimResponse represents the result of a claim attempt
type TaskClaimResponse struct {
	Success bool   `json:"success"`
	Reason  string `json:"reason,omitempty"`
	Task    *TaskAssignment `json:"task,omitempty"`
}

// NegotiateResponse is the response from the MCP server's /negotiate endpoint
type NegotiateResponse struct {
	URL         string `json:"url"`
	AccessToken string `json:"accessToken"`
}

// Client is a SignalR client for cloud agent pool mode
type Client struct {
	agentID     string
	agentRole   string
	mcpServerURL string
	
	connection signalr.Client
	hub        *AgentHub
	
	taskChan   chan TaskAssignment
	connected  bool
	mu         sync.RWMutex
	
	ctx        context.Context
	cancel     context.CancelFunc
}

// AgentHub implements signalr.ReceiverInterface for handling hub method invocations
type AgentHub struct {
	client *Client
}

// NewClient creates a new SignalR client for pool mode
func NewClient(agentID, agentRole, mcpServerURL string) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	
	client := &Client{
		agentID:      agentID,
		agentRole:    agentRole,
		mcpServerURL: strings.TrimSuffix(mcpServerURL, "/"),
		taskChan:     make(chan TaskAssignment, 10),
		ctx:          ctx,
		cancel:       cancel,
	}
	
	client.hub = &AgentHub{client: client}
	return client
}

// Connect establishes the SignalR connection to the MCP server
func (c *Client) Connect(ctx context.Context) error {
	// First, negotiate to get the SignalR connection URL and token
	negotiateURL := fmt.Sprintf("%s/negotiate?userId=%s", c.mcpServerURL, c.agentID)
	slog.Info("Negotiating SignalR connection", "url", negotiateURL)
	
	req, err := http.NewRequestWithContext(ctx, "GET", negotiateURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create negotiate request: %w", err)
	}
	
	// Set agent identification header for MCP server auth bypass
	req.Header.Set("X-Agent-Id", c.agentID)
	
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("negotiate request failed: %w", err)
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("negotiate failed with status %d", resp.StatusCode)
	}
	
	var negotiateResp NegotiateResponse
	if err := json.NewDecoder(resp.Body).Decode(&negotiateResp); err != nil {
		return fmt.Errorf("failed to decode negotiate response: %w", err)
	}
	
	slog.Info("Got SignalR connection info", "url", negotiateResp.URL)
	
	// Build WebSocket URL with access token
	wsURL := strings.Replace(negotiateResp.URL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
	wsURL = fmt.Sprintf("%s&access_token=%s", wsURL, negotiateResp.AccessToken)
	
	slog.Info("Connecting to SignalR WebSocket", "url", wsURL)
	
	// Create exponential backoff for reconnection
	bo := backoff.NewExponentialBackOff()
	bo.MaxElapsedTime = 5 * time.Minute
	bo.MaxInterval = 30 * time.Second
	
	// Create SignalR client with the token
	conn, err := signalr.NewClient(
		ctx,
		signalr.WithReceiver(c.hub),
		signalr.WithHttpConnection(ctx, wsURL),
		signalr.WithBackoff(func() backoff.BackOff {
			return bo
		}),
	)
	if err != nil {
		return fmt.Errorf("failed to create SignalR client: %w", err)
	}
	
	c.connection = conn
	
	// Start the connection
	conn.Start()
	
	// Wait for connection to be established
	errChan := conn.WaitForState(ctx, signalr.ClientConnected)
	if err := <-errChan; err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()
	
	slog.Info("SignalR connection established", "agentId", c.agentID, "role", c.agentRole)
	
	// Register as an agent in the pool
	if err := c.registerAgent(); err != nil {
		slog.Warn("Failed to register agent", "error", err)
		// Continue anyway - coordinator might not require registration
	}
	
	return nil
}

// registerAgent registers this agent with the coordinator
func (c *Client) registerAgent() error {
	result := <-c.connection.Invoke("RegisterAgent", c.agentID, c.agentRole)
	return result.Error
}

// SendStatus sends a status update to the coordinator
func (c *Client) SendStatus(status StatusUpdate) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	if !c.connected || c.connection == nil {
		return fmt.Errorf("not connected")
	}
	
	// Use Send for fire-and-forget (no response expected)
	err := <-c.connection.Send("AgentStatusUpdate", status)
	return err
}

// ClaimTask attempts to claim a task
func (c *Client) ClaimTask(taskID string) (*TaskClaimResponse, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	if !c.connected || c.connection == nil {
		return nil, fmt.Errorf("not connected")
	}
	
	request := TaskClaimRequest{
		TaskID:  taskID,
		AgentID: c.agentID,
	}
	
	result := <-c.connection.Invoke("ClaimTask", request)
	if result.Error != nil {
		return nil, result.Error
	}
	
	// Decode the response from the result value
	responseBytes, err := json.Marshal(result.Value)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal result: %w", err)
	}
	
	var response TaskClaimResponse
	if err := json.Unmarshal(responseBytes, &response); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}
	
	return &response, nil
}

// Tasks returns a channel that receives task assignments
func (c *Client) Tasks() <-chan TaskAssignment {
	return c.taskChan
}

// Close closes the SignalR connection
func (c *Client) Close() error {
	c.cancel()
	
	c.mu.Lock()
	defer c.mu.Unlock()
	
	c.connected = false
	if c.connection != nil {
		c.connection.Stop()
	}
	close(c.taskChan)
	
	return nil
}

// IsConnected returns whether the client is connected
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connected
}

// =============================================================================
// Hub method handlers (called by SignalR when server invokes these methods)
// =============================================================================

// TaskAvailable is called when a new task is available in the pool
// The agent should attempt to claim it if it matches its role
func (h *AgentHub) TaskAvailable(taskID string, role string, priority int) {
	slog.Info("Task available", "taskId", taskID, "role", role, "priority", priority)
	
	// Only consider tasks matching our role
	if role != "" && role != h.client.agentRole {
		slog.Debug("Task role mismatch, ignoring", "ourRole", h.client.agentRole, "taskRole", role)
		return
	}
	
	// Attempt to claim the task
	response, err := h.client.ClaimTask(taskID)
	if err != nil {
		slog.Error("Failed to claim task", "taskId", taskID, "error", err)
		return
	}
	
	if response.Success && response.Task != nil {
		slog.Info("Task claimed successfully", "taskId", taskID)
		h.client.taskChan <- *response.Task
	} else {
		slog.Debug("Task claim failed (already claimed)", "taskId", taskID, "reason", response.Reason)
	}
}

// TaskAssigned is called when the coordinator directly assigns a task to this agent
func (h *AgentHub) TaskAssigned(task TaskAssignment) {
	slog.Info("Task assigned directly", "taskId", task.TaskID, "issueKey", task.IssueKey)
	h.client.taskChan <- task
}

// Ping is called by the server to check if the agent is still alive
func (h *AgentHub) Ping() string {
	return "pong"
}

// Shutdown is called when the coordinator wants this agent to shut down
func (h *AgentHub) Shutdown(reason string) {
	slog.Info("Shutdown requested", "reason", reason)
	h.client.Close()
}
