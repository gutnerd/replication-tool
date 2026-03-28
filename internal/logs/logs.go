package logs

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
)

const (
	DefaultTailLines = 500
	MaxLines         = 10000
)

// DockerLogs runs docker logs --tail for the given container name or ID.
func DockerLogs(ctx context.Context, container string) ([]string, error) {
	container = strings.TrimSpace(container)
	if container == "" {
		return nil, fmt.Errorf("container name is empty")
	}
	cmd := exec.CommandContext(ctx, "docker", "logs", "--tail", fmt.Sprintf("%d", DefaultTailLines), container)
	out, err := cmd.CombinedOutput()
	return splitAndCap(out, err)
}

// KubectlLogs runs kubectl logs --tail for the given pod (or resource/name).
// namespace and container may be empty.
func KubectlLogs(ctx context.Context, namespace, pod, container string) ([]string, error) {
	pod = strings.TrimSpace(pod)
	if pod == "" {
		return nil, fmt.Errorf("pod name is empty")
	}
	args := []string{"logs", "--tail", fmt.Sprintf("%d", DefaultTailLines)}
	if ns := strings.TrimSpace(namespace); ns != "" {
		args = append(args, "-n", ns)
	}
	if c := strings.TrimSpace(container); c != "" {
		args = append(args, "-c", c)
	}
	args = append(args, pod)
	cmd := exec.CommandContext(ctx, "kubectl", args...)
	out, err := cmd.CombinedOutput()
	return splitAndCap(out, err)
}

func splitAndCap(out []byte, err error) ([]string, error) {
	s := strings.ReplaceAll(string(bytes.TrimSuffix(out, []byte("\n"))), "\r\n", "\n")
	lines := strings.Split(s, "\n")
	if len(lines) == 1 && lines[0] == "" {
		lines = nil
	}
	if len(lines) > MaxLines {
		head := fmt.Sprintf("… (truncated: showing last %d of %d lines)", MaxLines, len(lines))
		lines = append([]string{head}, lines[len(lines)-MaxLines:]...)
	}
	if len(lines) == 0 && err == nil {
		lines = []string{"(no output)"}
	}
	return lines, err
}
