# DevPulse — every command in one place.
# Windows: run these from Git Bash or WSL, or copy the command under each target.
#
#   make test                 run all unit tests (no cloud needed)
#   make demo                 run the full pipeline locally on demo data
#   --- on Google Cloud (set PROJECT first: export PROJECT=your-project-id) ---
#   make secrets              store GitHub token + Gemini key in Secret Manager
#   make build-poller         build the poller container with Cloud Build
#   make infra                create all resources with Terraform
#   make views                create the BigQuery dashboard views
#   make pipeline             start the Dataflow streaming job
#   make notifier             deploy the Slack/log alert notifier
#   make replay-demo          push demo events through the cloud pipeline
#   make stop                 drain the Dataflow job and pause polling (keeps data)
#   make teardown             delete everything

SHELL   := /bin/bash
PROJECT ?= your-gcp-project-id
REGION  ?= asia-south1
LLM     ?= gemini
IMAGE   := $(REGION)-docker.pkg.dev/$(PROJECT)/devpulse/poller:latest
BUCKET  := $(PROJECT)-devpulse-dataflow
TF      := terraform -chdir=terraform

.PHONY: test demo secrets build-poller infra views pipeline notifier replay-demo stop teardown

test:
	python -m unittest -v

demo:
	python -m pipeline.demo_data --out demo_events.jsonl
	python -m pipeline.local_run demo_events.jsonl --out local_output

secrets:
	gcloud services enable secretmanager.googleapis.com --project $(PROJECT)
	@read -s -p "GitHub token: " T; echo; printf "%s" "$$T" | \
	  gcloud secrets create github-token --data-file=- --project $(PROJECT) || \
	  printf "%s" "$$T" | gcloud secrets versions add github-token --data-file=- --project $(PROJECT)
	@read -s -p "Gemini API key (or 'none' to use the keyword model): " K; echo; printf "%s" "$$K" | \
	  gcloud secrets create gemini-api-key --data-file=- --project $(PROJECT) || \
	  printf "%s" "$$K" | gcloud secrets versions add gemini-api-key --data-file=- --project $(PROJECT)

build-poller:
	gcloud services enable artifactregistry.googleapis.com cloudbuild.googleapis.com --project $(PROJECT)
	gcloud artifacts repositories create devpulse --repository-format=docker \
	  --location=$(REGION) --project $(PROJECT) || true
	gcloud builds submit --project $(PROJECT) --region $(REGION) \
	  --config cloudbuild.poller.yaml --substitutions=_IMAGE=$(IMAGE) .

infra:
	$(TF) init
	$(TF) apply -var project_id=$(PROJECT) -var region=$(REGION) -var bq_location=$(REGION) \
	  -var poller_image=$(IMAGE)

views:
	for f in sql/views/*.sql; do \
	  sed "s/\$${PROJECT}/$(PROJECT)/g" $$f | bq query --use_legacy_sql=false --project_id=$(PROJECT); \
	done

pipeline:
	pip install -r pipeline/requirements.txt
	python -m pipeline.streaming_pipeline \
	  --runner DataflowRunner --project $(PROJECT) --region $(REGION) \
	  --job_name devpulse-stream --streaming \
	  --temp_location gs://$(BUCKET)/tmp --staging_location gs://$(BUCKET)/staging \
	  --service_account_email devpulse-dataflow@$(PROJECT).iam.gserviceaccount.com \
	  --setup_file ./setup.py --max_num_workers 2 --machine_type e2-standard-2 \
	  --input_subscription projects/$(PROJECT)/subscriptions/raw-events-dataflow \
	  --alerts_topic projects/$(PROJECT)/topics/alerts \
	  --dataset devpulse --llm $(LLM)

notifier:
	gcloud functions deploy devpulse-alert-notifier --gen2 --runtime python311 \
	  --region $(REGION) --project $(PROJECT) --source functions/alert_notifier \
	  --entry-point notify --trigger-topic alerts

replay-demo:
	pip install -r ingestion/requirements.txt
	python -m pipeline.demo_data --out demo_events.jsonl
	python -m ingestion.pubsub_publisher --project $(PROJECT) --topic raw-events \
	  --replay demo_events.jsonl --rate 20

stop:
	gcloud dataflow jobs drain $$(gcloud dataflow jobs list --region $(REGION) --project $(PROJECT) \
	  --status active --filter="name=devpulse-stream" --format="value(id)") \
	  --region $(REGION) --project $(PROJECT)
	gcloud scheduler jobs pause devpulse-poller-every-10-min --location $(REGION) --project $(PROJECT)

teardown: stop
	gcloud functions delete devpulse-alert-notifier --region $(REGION) --project $(PROJECT) --quiet || true
	$(TF) destroy -var project_id=$(PROJECT) -var region=$(REGION) -var bq_location=$(REGION) \
	  -var poller_image=$(IMAGE)
