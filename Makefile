# Makefile — Cinema Ticketing & Attendance Tracking
#
# Usage:
#   make build                        # build both images at v1.0.0
#   make build VERSION=v1.1.0         # build with a specific version tag
#   make push  REGISTRY=myrepo/       # push to a registry (trailing slash required)
#   make apply                        # kubectl apply -f k8s/
#   make delete                       # kubectl delete -f k8s/
#
# Variables:
#   VERSION   — image tag to use (default: v1.0.0)
#   REGISTRY  — registry prefix, e.g. "docker.io/myuser/" (default: empty = local)

VERSION  ?= v1.0.0
REGISTRY ?=

PIPELINE_IMAGE := $(REGISTRY)cinema-pipeline:$(VERSION)
WEB_IMAGE      := $(REGISTRY)cinema-web:$(VERSION)

.PHONY: build push apply delete help

## build: build cinema-pipeline and cinema-web images
build:
	docker build -t $(PIPELINE_IMAGE) .
	docker build -t $(WEB_IMAGE) -f Dockerfile.web .

## push: push both images to the registry (depends on build)
push: build
	docker push $(PIPELINE_IMAGE)
	docker push $(WEB_IMAGE)

## apply: apply all Kubernetes manifests in k8s/
apply:
	kubectl apply -f k8s/

## delete: delete all Kubernetes resources defined in k8s/
delete:
	kubectl delete -f k8s/

## help: list available targets
help:
	@grep -E '^## ' Makefile | sed 's/^## //'
