Resume Worker
=============

Go worker service for processing resume generation and optimization jobs.

Overview
--------

This worker service processes resume jobs by:

- Consuming jobs from RabbitMQ (``resume.jobs`` queue)
- Handling ``resume-gen`` jobs: Generate package (Resume, Cover Letter, CV)
- Handling ``resume-optimize`` jobs: Optimize resume for specific job postings
- Calling Resume Service for PDF/package generation
- Uploading generated files to Azure Blob Storage (for resume-gen)
- Publishing result events to RabbitMQ

Technology
----------

- Go 1.23

Environment Variables
---------------------

- ``RABBITMQ_URL`` - RabbitMQ connection URL
- ``RESULTS_EXCHANGE`` - Results exchange name (default: ``cp.results``)
- ``USE_LOCALSTACK`` - Use LocalStack (true/false)
- ``LOCALSTACK_ENDPOINT`` - LocalStack endpoint URL
- ``AZURE_STORAGE_ACCOUNT_NAME`` - Blob storage account name
- ``AZURE_STORAGE_ACCOUNT_KEY`` - Blob storage account key
- ``AZURE_STORAGE_CONTAINER_NAME`` - Container name (default: ``resumes``)
- ``RESUME_SERVICE_URL`` - Resume service endpoint (default: ``http://resume-service:8086``)
