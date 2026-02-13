package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/studojo/resume-worker/internal/blob"
	"github.com/studojo/resume-worker/internal/resume"
)

func main() {
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
	}
	resultsExchange := os.Getenv("RESULTS_EXCHANGE")
	if resultsExchange == "" {
		resultsExchange = "cp.results"
	}
	azureAccountName := os.Getenv("AZURE_STORAGE_ACCOUNT_NAME")
	azureAccountKey := os.Getenv("AZURE_STORAGE_ACCOUNT_KEY")
	azureContainerName := os.Getenv("AZURE_STORAGE_CONTAINER_NAME")
	if azureContainerName == "" {
		azureContainerName = "resumes"
	}
	useLocalstack := os.Getenv("USE_LOCALSTACK") == "true"
	localstackEndpoint := os.Getenv("LOCALSTACK_ENDPOINT")
	if localstackEndpoint == "" {
		localstackEndpoint = "http://localstack:4566"
	}
	resumeServiceURL := os.Getenv("RESUME_SERVICE_URL")
	if resumeServiceURL == "" {
		resumeServiceURL = "http://resume-service:8086"
	}

	// Setup blob storage
	var blobClient blob.Client
	var err error
	if useLocalstack {
		blobClient, err = blob.NewLocalstackClient(localstackEndpoint, azureAccountName, azureAccountKey, azureContainerName)
	} else {
		blobClient, err = blob.NewAzureClient(azureAccountName, azureAccountKey, azureContainerName)
	}
	if err != nil {
		slog.Error("blob client init failed", "error", err)
		os.Exit(1)
	}

	// Setup resume service client
	resumeClient := resume.NewClient(resumeServiceURL)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Connect to RabbitMQ
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		slog.Error("amqp dial failed", "error", err)
		os.Exit(1)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		slog.Error("amqp channel failed", "error", err)
		os.Exit(1)
	}
	defer ch.Close()

	// Declare exchange and queue
	if err := ch.ExchangeDeclare("cp.jobs", "topic", true, false, false, false, nil); err != nil {
		slog.Error("declare jobs exchange failed", "error", err)
		os.Exit(1)
	}
	if err := ch.ExchangeDeclare(resultsExchange, "topic", true, false, false, false, nil); err != nil {
		slog.Error("declare results exchange failed", "error", err)
		os.Exit(1)
	}

	// Declare queue for resume jobs
	q, err := ch.QueueDeclare("resume.jobs", true, false, false, false, nil)
	if err != nil {
		slog.Error("declare queue failed", "error", err)
		os.Exit(1)
	}
	// Bind to resume-gen, resume-optimize, and resume-preview routing keys
	for _, jobType := range []string{"resume-gen", "resume-optimize", "resume-preview"} {
		if err := ch.QueueBind(q.Name, "job."+jobType, "cp.jobs", false, nil); err != nil {
			slog.Error("bind queue failed", "error", err, "job_type", jobType)
			os.Exit(1)
		}
	}

	deliveries, err := ch.Consume(q.Name, "resume-worker", false, false, false, false, nil)
	if err != nil {
		slog.Error("consume failed", "error", err)
		os.Exit(1)
	}

	slog.Info("resume worker started", "queue", q.Name)

	for {
		select {
		case <-ctx.Done():
			slog.Info("worker shutting down")
			return
		case d, ok := <-deliveries:
			if !ok {
				slog.Warn("deliveries closed, reconnecting...")
				time.Sleep(5 * time.Second)
				return
			}
			go handleJob(ctx, ch, d, resumeClient, blobClient, resultsExchange)
		}
	}
}

type JobCommand struct {
	JobID         string          `json:"job_id"`
	Type          string          `json:"type"`
	UserID        string          `json:"user_id"`
	Payload       json.RawMessage `json:"payload"`
	CorrelationID string          `json:"correlation_id"`
}

func handleJob(ctx context.Context, ch *amqp.Channel, d amqp.Delivery, resumeClient *resume.Client, blobClient blob.Client, resultsExchange string) {
	var cmd JobCommand
	if err := json.Unmarshal(d.Body, &cmd); err != nil {
		slog.Error("unmarshal job command failed", "error", err, "body", string(d.Body))
		_ = d.Nack(false, false)
		return
	}

	slog.Info("processing job", "job_id", cmd.JobID, "type", cmd.Type)

	var resultJSON []byte

	switch cmd.Type {
	case "resume-gen":
		// Parse payload to check if it's a package request
		var payloadMap map[string]interface{}
		if err := json.Unmarshal(cmd.Payload, &payloadMap); err != nil {
			slog.Error("unmarshal payload failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("invalid payload: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		resumeData, _ := json.Marshal(payloadMap["resume"])
		jobTitle, _ := payloadMap["job_title"].(string)
		company, _ := payloadMap["company"].(string)
		jobDescription, _ := payloadMap["job_description"].(string)

		// Always generate package (zip with Resume, Cover Letter, CV)
		zipData, err := resumeClient.GeneratePackage(ctx, resumeData, jobTitle, company, jobDescription)
		if err != nil {
			slog.Error("package generation failed", "job_id", cmd.JobID, "error", err)
			errMsg := err.Error()
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		tmpFile, err := resume.SaveZipToTemp(zipData)
		if err != nil {
			slog.Error("save zip to temp failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("save zip failed: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}
		defer os.Remove(tmpFile)

		// Upload to blob storage
		downloadURL, err := blobClient.Upload(ctx, cmd.JobID, tmpFile)
		if err != nil {
			slog.Error("upload failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("upload failed: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		// Publish success result
		resultJSON, _ = json.Marshal(map[string]string{"download_url": downloadURL, "filename": "resume-package.zip"})
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "COMPLETED", resultJSON, nil)
		_ = d.Ack(false)
		slog.Info("job completed", "job_id", cmd.JobID, "download_url", downloadURL)

	case "resume-optimize":
		// Parse payload to extract resume and job info
		var payloadMap map[string]interface{}
		if err := json.Unmarshal(cmd.Payload, &payloadMap); err != nil {
			slog.Error("unmarshal payload failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("invalid payload: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		resumeData, _ := json.Marshal(payloadMap["resume"])
		jobTitle, _ := payloadMap["job_title"].(string)
		company, _ := payloadMap["company"].(string)
		jobDescription, _ := payloadMap["job_description"].(string)

		// Optimize resume
		optimized, err := resumeClient.OptimizeResume(ctx, resumeData, jobTitle, company, jobDescription)
		if err != nil {
			slog.Error("resume optimization failed", "job_id", cmd.JobID, "error", err)
			errMsg := err.Error()
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		// Publish success result with optimized resume JSON
		resultJSON = optimized
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "COMPLETED", resultJSON, nil)
		_ = d.Ack(false)
		slog.Info("resume optimization completed", "job_id", cmd.JobID)

		// Publish email event for resume optimization
		eventsExchange := "cp.events"
		if err := ch.ExchangeDeclare(eventsExchange, "topic", true, false, false, false, nil); err != nil {
			slog.Warn("failed to declare events exchange", "error", err)
		} else {
			resumeName := "Resume"
			if name, ok := payloadMap["resume"].(map[string]interface{})["name"].(string); ok {
				resumeName = name
			}
			emailEvent := map[string]interface{}{
				"user_id":             cmd.UserID,
				"job_id":              cmd.JobID,
				"resume_name":         resumeName,
				"improvements_summary": "Your resume has been optimized for the position.",
			}
			eventBody, _ := json.Marshal(emailEvent)
			_ = ch.PublishWithContext(ctx, eventsExchange, "event.resume.optimized", false, false, amqp.Publishing{
				ContentType:  "application/json",
				Body:         eventBody,
				DeliveryMode: amqp.Persistent,
			})
			slog.Info("published resume optimized event", "user_id", cmd.UserID, "job_id", cmd.JobID)
		}

	case "resume-preview":
		// Parse payload to extract resume data and template_id
		var payloadMap map[string]interface{}
		if err := json.Unmarshal(cmd.Payload, &payloadMap); err != nil {
			slog.Error("unmarshal payload failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("invalid payload: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		resumeData, _ := json.Marshal(payloadMap["resume"])
		templateID, _ := payloadMap["template_id"].(string)

		// Generate preview PDF (quick, no zip, no cover letter)
		pdfData, err := resumeClient.GeneratePreview(ctx, resumeData, templateID)
		if err != nil {
			slog.Error("preview generation failed", "job_id", cmd.JobID, "error", err)
			errMsg := err.Error()
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		// Save PDF to temp file
		tmpFile, err := resume.SavePDFToTemp(pdfData)
		if err != nil {
			slog.Error("save pdf to temp failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("save pdf failed: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}
		defer os.Remove(tmpFile)

		// Upload to blob storage with short TTL (24h) - use preview prefix
		previewJobID := fmt.Sprintf("preview-%s", cmd.JobID)
		downloadURL, err := blobClient.Upload(ctx, previewJobID, tmpFile)
		if err != nil {
			slog.Error("upload preview failed", "job_id", cmd.JobID, "error", err)
			errMsg := fmt.Sprintf("upload failed: %v", err)
			publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
			_ = d.Ack(false)
			return
		}

		// Publish success result with preview URL
		resultJSON, _ = json.Marshal(map[string]string{"preview_url": downloadURL, "filename": "resume-preview.pdf"})
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "COMPLETED", resultJSON, nil)
		_ = d.Ack(false)
		slog.Info("preview job completed", "job_id", cmd.JobID, "preview_url", downloadURL)

	default:
		slog.Error("unknown job type", "job_id", cmd.JobID, "type", cmd.Type)
		errMsg := fmt.Sprintf("unknown job type: %s", cmd.Type)
		publishResult(ch, resultsExchange, cmd.JobID, cmd.Type, cmd.CorrelationID, "FAILED", nil, &errMsg)
		_ = d.Ack(false)
		return
	}
}

func publishResult(ch *amqp.Channel, exchange, jobID, jobType, correlationID, status string, result []byte, errMsg *string) {
	routingKey := "result." + jobType
	event := map[string]interface{}{
		"job_id":         jobID,
		"type":            jobType,
		"status":          status,
		"correlation_id":  correlationID,
	}
	if len(result) > 0 {
		var resultObj interface{}
		if err := json.Unmarshal(result, &resultObj); err == nil {
			event["result"] = resultObj
		} else {
			event["result"] = json.RawMessage(result)
		}
	}
	if errMsg != nil {
		event["error"] = *errMsg
	}
	body, err := json.Marshal(event)
	if err != nil {
		slog.Error("marshal result event failed", "job_id", jobID, "error", err)
		return
	}
	err = ch.PublishWithContext(context.Background(), exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		Body:         body,
		DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		slog.Error("publish result failed", "job_id", jobID, "status", status, "error", err)
	} else {
		slog.Info("published result", "job_id", jobID, "status", status)
	}
}
