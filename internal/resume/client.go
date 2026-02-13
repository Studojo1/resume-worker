package resume

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// Client calls the resume service HTTP API.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient creates a new resume service client.
func NewClient(baseURL string) *Client {
	if baseURL == "" {
		baseURL = os.Getenv("RESUME_SERVICE_URL")
		if baseURL == "" {
			baseURL = "http://resume-service:8086"
		}
	}
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 5 * time.Minute,
		},
	}
}

// GeneratePDF generates a PDF from resume JSON.
func (c *Client) GeneratePDF(ctx context.Context, resumeJSON []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/make-resume", bytes.NewReader(resumeJSON))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("resume service returned %d: %s", resp.StatusCode, string(body))
	}

	pdf, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	return pdf, nil
}

// OptimizeResume optimizes a resume for a job description.
func (c *Client) OptimizeResume(ctx context.Context, resumeJSON []byte, jobTitle, company, jobDescription string) ([]byte, error) {
	var resumeData map[string]interface{}
	if err := json.Unmarshal(resumeJSON, &resumeData); err != nil {
		return nil, fmt.Errorf("unmarshal resume: %w", err)
	}

	payload := map[string]interface{}{
		"resume":          resumeData,
		"job_title":       jobTitle,
		"company":         company,
		"job_description": jobDescription,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/optimize-resume", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("resume service returned %d: %s", resp.StatusCode, string(respBody))
	}

	optimized, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	return optimized, nil
}

// GeneratePreview generates a quick PDF preview from resume JSON.
func (c *Client) GeneratePreview(ctx context.Context, resumeJSON []byte, templateID string) ([]byte, error) {
	var resumeData map[string]interface{}
	if err := json.Unmarshal(resumeJSON, &resumeData); err != nil {
		return nil, fmt.Errorf("unmarshal resume: %w", err)
	}

	payload := map[string]interface{}{
		"resume": resumeData,
	}
	if templateID != "" {
		payload["template_id"] = templateID
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/preview", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("resume service returned %d: %s", resp.StatusCode, string(body))
	}

	pdf, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	return pdf, nil
}

// GeneratePackage generates a zip file with Resume, Cover Letter, and CV.
func (c *Client) GeneratePackage(ctx context.Context, resumeJSON []byte, jobTitle, company, jobDescription string) ([]byte, error) {
	var resumeData map[string]interface{}
	if err := json.Unmarshal(resumeJSON, &resumeData); err != nil {
		return nil, fmt.Errorf("unmarshal resume: %w", err)
	}

	payload := map[string]interface{}{
		"resume":          resumeData,
		"job_title":       jobTitle,
		"company":         company,
		"job_description": jobDescription,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", c.baseURL+"/generate-package", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("resume service returned %d: %s", resp.StatusCode, string(respBody))
	}

	zipData, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	return zipData, nil
}

// SavePDFToTemp saves PDF bytes to a temporary file and returns the path.
func SavePDFToTemp(pdf []byte) (string, error) {
	tmpDir := os.TempDir()
	tmpFile := filepath.Join(tmpDir, fmt.Sprintf("resume-%d.pdf", time.Now().UnixNano()))
	if err := os.WriteFile(tmpFile, pdf, 0644); err != nil {
		return "", fmt.Errorf("write temp file: %w", err)
	}
	return tmpFile, nil
}

// SaveZipToTemp saves zip bytes to a temporary file and returns the path.
func SaveZipToTemp(zipData []byte) (string, error) {
	tmpDir := os.TempDir()
	tmpFile := filepath.Join(tmpDir, fmt.Sprintf("resume-package-%d.zip", time.Now().UnixNano()))
	if err := os.WriteFile(tmpFile, zipData, 0644); err != nil {
		return "", fmt.Errorf("write temp file: %w", err)
	}
	return tmpFile, nil
}
