VERSION ?= v1.0.0
REGISTRY ?= 
PIPELINE_IMAGE := cinema-pipeline:$(VERSION)
WEB_IMAGE := cinema-web:$(VERSION)

# If REGISTRY is set, prefix images with it (e.g. REGISTRY=myrepo/)
ifdef REGISTRY
	PIPELINE_TAG := $(REGISTRY)$(PIPELINE_IMAGE)
	WEB_TAG := $(REGISTRY)$(WEB_IMAGE)
else
	PIPELINE_TAG := $(PIPELINE_IMAGE)
	WEB_TAG := $(WEB_IMAGE)
endif

.PHONY: build push apply delete

## build: build both cinema-pipeline and cinema-web images
build:
	docker build -t $(PIPELINE_TAG) -f Dockerfile .
	docker build -t $(WEB_TAG) -f Dockerfile.web .

## push: push both images to the registry (requires REGISTRY to be set)
push:
	docker push $(PIPELINE_TAG)
	docker push $(WEB_TAG)

## apply: apply all Kubernetes manifests in k8s/
apply:
	kubectl apply -f k8s/

## delete: delete all Kubernetes resources defined in k8s/
delete:
	kubectl delete -f k8s/

## help: list available targets
help:
	@grep -E '^## ' Makefile | sed 's/^## //'
