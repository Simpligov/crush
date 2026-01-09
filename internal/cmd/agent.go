package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/charmbracelet/crush/internal/agent/tools/mcp"
	"github.com/charmbracelet/crush/internal/event"
	"github.com/spf13/cobra"
)

// TaskAssignment represents a task received from SignalR
type TaskAssignment struct {
	TaskID   string `json:"taskId"`
	Prompt   string `json:"prompt"`
	IssueKey string `json:"issueKey,omitempty"`
	Workflow string `json:"workflow,omitempty"`
}

// StatusUpdate represents a status update to send via SignalR
type StatusUpdate struct {
	AgentID  string `json:"agentId"`
	TaskID   string `json:"taskId"`
	Status   string `json:"status"` // working, completed, error
	Message  string `json:"message,omitempty"`
	Progress int    `json:"progress,omitempty"` // 0-100
}

var agentCmd = &cobra.Command{
	Use:   "agent",
	Short: "Run as a cloud agent daemon",
	Long: `Run Crush as a cloud agent that waits for MCP to initialize,
connects to SignalR for task delivery, and processes tasks as they arrive.

This mode is designed for running in Kubernetes pods where tasks are
delivered via SignalR rather than command-line arguments.`,
	Example: `
# Run as an agent with SignalR
crush agent --signalr-url http://simplidev-mcp/signalr --agent-id ca-abc123

# Run with MCP wait timeout
crush agent --signalr-url http://simplidev-mcp/signalr --agent-id ca-abc123 --mcp-timeout 30s

# Run a single task and exit (no SignalR, for testing)
crush agent --task "List all files in the current directory"
  `,
	RunE: runAgent,
}

func init() {
	agentCmd.Flags().String("signalr-url", "", "SignalR hub URL for receiving tasks")
	agentCmd.Flags().String("agent-id", "", "Agent ID for SignalR subscription")
	agentCmd.Flags().Duration("mcp-timeout", 30*time.Second, "Timeout waiting for MCP servers to connect")
	agentCmd.Flags().String("task", "", "Single task to execute (for testing, bypasses SignalR)")
	agentCmd.Flags().Bool("wait-for-mcp", true, "Wait for all MCP servers to connect before accepting tasks")
}

func runAgent(cmd *cobra.Command, args []string) error {
	signalrURL, _ := cmd.Flags().GetString("signalr-url")
	agentID, _ := cmd.Flags().GetString("agent-id")
	mcpTimeout, _ := cmd.Flags().GetDuration("mcp-timeout")
	singleTask, _ := cmd.Flags().GetString("task")
	waitForMCP, _ := cmd.Flags().GetBool("wait-for-mcp")

	// Cancel on SIGINT or SIGTERM
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, os.Kill)
	defer cancel()

	slog.Info("Starting Crush agent", "agentId", agentID, "signalrUrl", signalrURL)

	// Set up the application
	app, err := setupApp(cmd)
	if err != nil {
		return fmt.Errorf("failed to setup app: %w", err)
	}
	defer app.Shutdown()

	if !app.Config().IsConfigured() {
		return fmt.Errorf("no providers configured - please run 'crush' to set up a provider interactively")
	}

	event.SetNonInteractive(true)
	event.AppInitialized()

	// Wait for MCP servers to be ready
	if waitForMCP {
		fmt.Println("INFO: Waiting for MCP servers to initialize (timeout:", mcpTimeout, ")")
		slog.Info("Waiting for MCP servers to initialize", "timeout", mcpTimeout)
		if err := waitForMCPReady(ctx, mcpTimeout); err != nil {
			fmt.Println("WARN: MCP initialization issue:", err)
			slog.Warn("MCP initialization issue", "error", err)
			// Continue anyway - some MCP servers might be optional
		} else {
			fmt.Println("INFO: MCP initialization complete")
		}
	}

	// Log available MCP tools
	var toolCount int
	var toolNames []string
	for serverName, serverTools := range mcp.Tools() {
		for _, t := range serverTools {
			toolCount++
			toolNames = append(toolNames, fmt.Sprintf("%s/%s", serverName, t.Name))
		}
	}
	slog.Info("MCP initialization complete", "toolCount", toolCount)
	fmt.Println("INFO: MCP tool count:", toolCount)
	if toolCount > 0 {
		slog.Debug("Available MCP tools", "tools", strings.Join(toolNames, ", "))
		
		// IMPORTANT: Reinitialize the agent AFTER MCP tools are discovered
		// The initial agent was created before MCP initialization completed
		fmt.Println("INFO: Reinitializing agent with MCP tools...")
		if err := app.InitCoderAgent(ctx); err != nil {
			fmt.Println("WARN: Failed to reinitialize agent with MCP tools:", err)
			slog.Warn("Failed to reinitialize agent with MCP tools", "error", err)
		} else {
			fmt.Println("INFO: Agent reinitialized with MCP tools")
		}
	}

	// If a single task was provided, run it and exit
	if singleTask != "" {
		slog.Info("Running single task", "task", singleTask)
		return app.RunNonInteractive(ctx, os.Stdout, singleTask, false)
	}

	// If no SignalR URL, run in stdin mode
	if signalrURL == "" {
		slog.Info("No SignalR URL provided, reading task from stdin")
		task, err := io.ReadAll(os.Stdin)
		if err != nil {
			return fmt.Errorf("failed to read from stdin: %w", err)
		}
		if len(task) == 0 {
			return fmt.Errorf("no task provided via stdin")
		}
		return app.RunNonInteractive(ctx, os.Stdout, string(task), false)
	}

	// TODO: Implement SignalR connection
	// For now, use a simple HTTP polling approach as a fallback
	slog.Info("Connecting to task delivery endpoint", "url", signalrURL, "agentId", agentID)

	// Main agent loop
	for {
		select {
		case <-ctx.Done():
			slog.Info("Agent shutdown requested")
			return nil
		default:
			// Poll for tasks (temporary until SignalR is implemented)
			task, err := pollForTask(ctx, signalrURL, agentID)
			if err != nil {
				slog.Debug("No task available", "error", err)
				time.Sleep(5 * time.Second)
				continue
			}

			if task != nil {
				slog.Info("Received task", "taskId", task.TaskID, "issueKey", task.IssueKey)

				// Send status update: working
				sendStatusUpdate(signalrURL, StatusUpdate{
					AgentID: agentID,
					TaskID:  task.TaskID,
					Status:  "working",
				})

				// Execute the task
				err := app.RunNonInteractive(ctx, os.Stdout, task.Prompt, false)

				if err != nil {
					slog.Error("Task failed", "taskId", task.TaskID, "error", err)
					sendStatusUpdate(signalrURL, StatusUpdate{
						AgentID: agentID,
						TaskID:  task.TaskID,
						Status:  "error",
						Message: err.Error(),
					})
				} else {
					slog.Info("Task completed", "taskId", task.TaskID)
					sendStatusUpdate(signalrURL, StatusUpdate{
						AgentID:  agentID,
						TaskID:   task.TaskID,
						Status:   "completed",
						Progress: 100,
					})
				}
			}
		}
	}
}

// waitForMCPReady waits for MCP servers to connect or timeout
func waitForMCPReady(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	checkCount := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			checkCount++
			states := mcp.GetStates()
			
			if checkCount == 1 || checkCount%10 == 0 {
				fmt.Printf("DEBUG: MCP check #%d, states count: %d\n", checkCount, len(states))
			}
			
			if len(states) == 0 {
				if time.Now().After(deadline) {
					return fmt.Errorf("no MCP servers configured")
				}
				continue
			}

			allReady := true
			anyConnected := false
			var errors []string

			for name, info := range states {
				if checkCount == 1 {
					fmt.Printf("DEBUG: MCP server '%s' state: %s\n", name, info.State.String())
				}
				switch info.State {
				case mcp.StateConnected:
					anyConnected = true
					fmt.Printf("INFO: MCP server '%s' connected with %d tools\n", name, info.Counts.Tools)
					slog.Info("MCP server connected", "name", name, "tools", info.Counts.Tools)
				case mcp.StateStarting:
					allReady = false
				case mcp.StateError:
					errors = append(errors, fmt.Sprintf("%s: %v", name, info.Error))
					fmt.Printf("ERROR: MCP server '%s' error: %v\n", name, info.Error)
				case mcp.StateDisabled:
					// Disabled servers don't count
				}
			}

			if allReady {
				if anyConnected {
					return nil
				}
				if len(errors) > 0 {
					return fmt.Errorf("MCP connection errors: %s", strings.Join(errors, "; "))
				}
				return nil
			}

			if time.Now().After(deadline) {
				if anyConnected {
					slog.Warn("MCP timeout reached, but some servers connected")
					return nil
				}
				return fmt.Errorf("timeout waiting for MCP servers")
			}
		}
	}
}

// pollForTask polls the server for a task (temporary until SignalR is implemented)
func pollForTask(ctx context.Context, signalrURL, agentID string) (*TaskAssignment, error) {
	// This is a temporary implementation until SignalR client is added
	// For now, we'll use a simple HTTP endpoint
	url := fmt.Sprintf("%s/api/agent/%s/task", signalrURL, agentID)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
		return nil, nil // No task available
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	var task TaskAssignment
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return nil, err
	}

	return &task, nil
}

// sendStatusUpdate sends a status update to the server
func sendStatusUpdate(signalrURL string, status StatusUpdate) {
	// This is a temporary implementation until SignalR client is added
	url := fmt.Sprintf("%s/api/agent/status", signalrURL)

	body, err := json.Marshal(status)
	if err != nil {
		slog.Error("Failed to marshal status update", "error", err)
		return
	}

	resp, err := http.Post(url, "application/json", strings.NewReader(string(body)))
	if err != nil {
		slog.Warn("Failed to send status update", "error", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		slog.Warn("Status update failed", "status", resp.StatusCode)
	}
}
